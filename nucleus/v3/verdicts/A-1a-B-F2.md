Card: A-1a-B-F2
Class: core
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-5 (high)
Gate-session: claude-code session 67bef530-982d-4ec9-bb8b-57259e37ab97 (T3 Code review sub-agent of the orchestrator in T3 thread 45584af2; independent P gate; this agent wrote neither the card nor its commits)
Date: 2026-11-28
Gate-exit: GATE EXIT=0
Commit: 81283d4ad49427d622f04cd19c4fccb6323da9e6
Mutants: BASELINE self-test 63/0 + xtask unit green; X1-X20, X23-X33, X35-X45 (42) -> every named self-test case / unit test caught, none missing; X21 -> GS29, GS30; X22 -> GS1, GS2, GS3, GS16, GS21, GS29, GS30 (plus the known load row "runner e2e: Z"); own: MY1-RAW-SEGMENT -> raw_identifiers_are_names_never_keywords (self-test UNCAUGHT), MY2-USE-AS-IGNORED -> B6-ALIAS-USE, B6-ALIAS-REEXPORT, B6-GLOB-UNDER-ALIAS, MY3-INCLUDE-PAREN-ONLY -> include_and_path_directives_are_found_whatever_the_context (self-test UNCAUGHT), MY4-STEM-LEG-AS-FILE -> include_and_path_targets_are_judged_against_the_crate_directory (self-test UNCAUGHT)
Followups: none

## Gate run

- Scaffold `fresh-gate.sh` and `git-env.sh` came from GATE-PROMPT step 1's shallow `--no-local` clone. Scaffold id 17f5ee9242d853b4728155c6cd39cc1fb6508505, no `EXTRACT FAILED`.
- Run once, under `systemd-run --user --scope --quiet -p CPUWeight=10000 --`, with `TMPDIR=/var/tmp/…` and `CARGO_TARGET_DIR=~/.cache/nv3-target/gate-A-1a-B-F2`. No re-run was needed. stderr was empty.
- Lines, verbatim:
  - `fresh-gate: commit 81283d4ad49427d622f04cd19c4fccb6323da9e6`, `fresh-gate: base 17f5ee9242d853b4728155c6cd39cc1fb6508505`, `fresh-gate: checks passed (5091 files hashed in 1.85 s)`, `fresh-gate: 2 file(s) matched through their eol conversion`
  - `STEP test EXIT=0`, `STEP clippy EXIT=0`, `STEP fmt EXIT=0`, `STEP deny EXIT=0`, `STEP wasm32 EXIT=0`, `STEP core-paths-selftest EXIT=0`
  - `gate: enforcement-tests runs: the change touches the tooling: nucleus/v3/scripts/check-api-surface.sh nucleus/v3/scripts/gate.sh nucleus/v3/scripts/test-enforcement.sh`, then `STEP enforcement-tests EXIT=0`. No `FAIL` line anywhere. GS29, GS30 and the AS1 row print `ok`.
  - `api-surface: self-test: 63 case(s), 0 failed`, `STEP api-surface-selftest EXIT=0`, `api-surface: no files in scope`, `STEP api-surface EXIT=0`
  - Literal last line `GATE EXIT=0`, exit 0.
- No load rows appeared. `$fg` was removed afterwards.
- Scope: the diff touches only the card's 7 Touch-only files. Numstat matches Limits 3–5: gate.sh +6/−0, test-enforcement.sh +26/−2, allowlist comments only.

## Findings (defects: REWORK)

1. **B2 is not closed: `include!` and `#[path]` reached under another name.** The detector matches the literal token `include` followed by `!`, and the literal token `path` followed by `=`. Each probe below prints `api-surface: 1 file(s) clean`, exit 0, and the fixture compiles (`cargo check` exit 0). The fixture is the self-test's own `fx`, with the `nucleus-store` of Work 4a, and the allowlist holds `nucleus_store::page::SLOT` only.
   - P1: `use std::include as inc;` then `inc!("inc.txt")`, where `inc.txt` holds `nucleus_store::BTree::open(7).root_page()`.
   - P2: `macro_rules! m { ($i:ident) => { $i!("inc.txt") } }` with `m!(include)`.
   - P3: `macro_rules! m { ($a:ident) => { #[$a = "hidden.txt"] pub mod hidden; } }` with `m!(path);`, where `hidden.txt` calls `nucleus_store::BTree::open`.
   The B2 claim of Work 1d ("every `include!` and `#[path = …]` … is found, whatever the context") does not hold. One possible fix, fail-closed: refuse the identifier `include` (and `path`) anywhere outside a recognised literal-target directive. That covers a `use … as`, a macro argument, and `$x!` / `#[$x = …]`, where `$x` is a macro variable before `!` or as an attribute path. The self-test needs a case for each.

2. **B6 is not closed under every name (J3).** Each probe is lint-clean and compiles. The allowlist holds `nucleus_store::BTree` (or the module named in P5).
   - P4b `Self`: `impl Ext for nucleus_store::BTree { fn go() -> usize { let _t = Self::open(7); <Self>::CAP } }`. Here `Self` (and `<Self>`) is a name for the listed type that `Aliases` never binds.
   - P5, a module or crate-root entry: the allowlist holds `nucleus_store::tree`, and the code reads `use nucleus_store::tree::BTree; let t = BTree::open(7); t.root_page()`. `withheld()` reads only the entries whose last segment is a type, so a type *below* a listed module is never in `held`. Only the fully written long form `nucleus_store::tree::BTree::open` goes through `admits`. Work 1e's "a crate-root entry withholds them too" is true of that long form alone.
   - P6b, a `use` inside a macro body: `macro_rules! m { () => { use nucleus_store::BTree as T; } } m!(); T::open(7); T::CAP`. `aliases()` reads `use` and `type` only in `Ctx::Code`.
   - P12b, a `type` alias inside a macro body: `macro_rules! m { ($n:ident) => { pub type $n = nucleus_store::BTree; } } m!(T); T::open(7); T::CAP`.
   - P7, the method form across files: `a.rs` has `pub fn mk() -> nucleus_store::BTree { nucleus_store::BTree::new() }` (with `BTree::new` listed). `lib.rs` has `a::mk().root_page()`. `lib.rs` names neither the type nor an alias, so `named` is false and `.root_page` is free. The card's premise is false: "a file that names neither cannot hold a value of the type except through such a name". Type inference, a struct field, `Deref` and a function return all carry the value into a file that never names the type, and so does another standard-tier crate. Self-test case `B6-RECEIVER-FAR-FILE` pins this hole as "clean", and mutant X36 guards it. The per-file scope (judgement call 3) trades a fail-open hole for fewer false positives. In a tier-R lint that is the wrong side.

3. **A seventh bypass, a class the card does not name: a proc-macro crate under `crates/`.** P8: `crates/zz-pm` has `[lib] proc-macro = true` and no dependency at all. Its function returns `"::nucleus_store::BTree::open(7).root_page()".parse().unwrap_or_default()`. `zz-std` depends on it and on `nucleus-store`, and calls `zz_pm::go!()`. The lint prints `dependencies and targets of 2 standard-tier crate(s) checked` and `2 file(s) clean`, exit 0, and the fixture compiles. The card's disclosure ("a name concatenated by a proc macro (`paste!`) … needs a new dependency") is wrong here: `proc_macro` ships with the toolchain, and the crate is a standard-tier crate under `crates/`. A build script that writes Rust text into the crate is the same class. `api_deps` already reads every target's `kind`, so refusing a `proc-macro` or `custom-build` target in a standard-tier crate is a one-rule, fail-closed fix (or a P-listed exception).

4. **The self-test's shell-error hygiene check never fires (Work 4c).** `run_case` has `[ "$st_out" != *"unbound variable"* ] || st_left=…`. `[` does no pattern matching, so this compares against the literal text `*unbound variable*` (after any pathname expansion) and is true for every real output. Checked: with `st_out='line 3: x: unbound variable'` it leaves `st_left` empty. The temporary-directory half of the check works (X23 is caught by it). Use `[[ $st_out != *"unbound variable"* ]]` or a `case` statement.

## Bypasses of the card (reproduced on fresh fixtures)

The base is the lint at 0894bebc: its xtask built from a fresh extract, and its script with only `cd` and the xtask call pointed at the fixture. "After" is the card's real `lint`, through its real xtask. Every fixture compiles (`cargo check` exit 0).

| Bypass | Base | After |
|---|---|---|
| B1 `via!(nucleus_store)` | `1 file(s) clean`, 0 | refused: "`nucleus_store` is used as a bare identifier …", 1 |
| B2 `include!("inc.txt")` | clean, 0 | refused: "`include!` of `inc.txt` … not a `.rs` file", 1 |
| B2 `#[path = "hidden.txt"]` | clean, 0 | refused: "`#[path = …]` of `hidden.txt` …", 1 |
| B3 `package = 'nucleus-store'` | clean, 0 | refused: "dependency `st`: the core crate `nucleus-store` renamed …", 1 |
| B3 `"nucleus-store"` | clean, 0 | refused, same line, 1 |
| B4 symlinked `src/l.rs` | clean, 0 | refused: "a symbolic link under a non-core crate: crates/zz-std/src/l.rs -> …", 1 |
| B5 `spikes/zz-shim` re-export | clean, 0 | refused: "a path dependency outside `crates/` …", 1 |
| B6 `BTree::open`, `t.root_page()`, `BTree::new` | clean, 0 | 4 violations (long form, short form, method form ×2), 1 |

All six, as the Goal writes them, are closed. Findings 1–3 are the variants and the new class the new rules miss.

## False positives on real code (none)

- **The scaffold 17f5ee92, with the card's 6 lint files overlaid** prints `api-surface: no files in scope`, exit 0. That is the base's line (Acceptance line 3).
- **C-1a's `nucleus-wire`, from `card/v3-C-1a` (958b4414), copied into that tree** prints `api-surface: dependencies and targets of 1 standard-tier crate(s) checked` and `api-surface: 14 file(s) clean`, exit 0. Its `examples/smoke_server.rs:12` `#[path = "../tests/support/mod.rs"]` is allowed.
- **Parser identity.** The base xtask (0894bebc) and the card's xtask, both in the old command form with an empty allowlist, were run on all 104 `.rs` files of nucleus-store and nucleus-env at 17f5ee92. Each prints 699 lines, byte-identical (`cmp`).

## STEP/GATE readers

All of these are unaffected:
- `gate_passed` needs rc 0 and a last line of exactly `GATE EXIT=0`. The new step prints before that line, never last.
- `failure_text` lists column-0 `STEP \S+ EXIT=[1-9]…` lines. The new step's `STEP api-surface-selftest EXIT=1` is listed like any other step. The self-test's own lines start `ok   `, `FAIL ` or `api-surface:`, and the lint output it shows is indented.
- `fresh-gate.sh` passes stdout through, and its last line stays gate.sh's.
- `promote-pass.sh` reads `tail -n 1`.
- The suite: `gs_skipped` gains the step, and GS29/GS30 pin each step's status. X21/X22 confirm the suite catches a broken wiring.

## Rulings

- **J1, the self-test as an always-run gate step: upheld.** Its inputs (`xtask/`, the layout of `crates/`) are outside the enforcement trigger. It is deterministic. It cost 13–43 s per run here, including the xtask build.
- **J2, `include!`/`#[path]` follow only a plain `.rs` literal inside the crate: upheld as a target rule.** It is fail-closed, and C-1a's legitimate use passes. The detector in front of it is defeated by renaming (finding 1); that is the defect, not the rule.
- **J3, "B6 closes associated items under every name": not upheld.** See finding 2. `Self`, a type under a listed module, aliases bound inside a macro, and values whose type is inferred in a file that never names it all escape. The method form's per-file scope must go: refuse a withheld name after a dot across all standard-tier code, as the first draft did, and accept the `Env::open` collision. The remedy for a collision is to list the item, which is the reviewed act.
- **J4, B5 as a bound on `crates/`: upheld.** Git and registry sources are already limited by `deny.toml` `[sources]` (`unknown-git = "deny"`, `allow-git = []`). The proc-macro class (finding 3) is orthogonal to the bound.
- **ESCALATE 1: acceptable.** An entry for a type no longer admits its inherent fns and consts, so A-1a-B-F1/B-00 must list each one. This is the fail-closed reading verdicts/A-1a-B.md asked for. The cost is entry count, decided item by item in a P-reviewed file, and that is right for the transaction-port move. With J3's fix (method form across the whole tier), B-00 should expect more same-name collisions and list those items too.
- **ESCALATE 2: acceptable.** A rare `#[path]` that climbs out of the crate directory is refused, failing closed.

## Notes

- NIT: Work 1d's sentence "a path with `..` that would leave it from the file's directory is refused whatever lies deeper" is right, but rustc resolves `#[path]` inside nested inline modules from a deeper directory than the lint's two bases. This is harmless: the lint's base is shallower, so any target it allows stays inside the crate for rustc too. Saying so in the doc comment would help the next reader.
- NIT: the self-test does not pin a raw segment below a core root (MY1), a bracket- or brace-delimited `include!` (MY3), or the stem leg of `target_problem` (MY4). The unit tests catch all three. A self-test case each would make the self-test stand on its own.
- NIT: the card says "parser gives identical output on 101 files" at f7e6c715. At 17f5ee92 it is 104 files and 699 lines, still identical.
- The original six bypasses, as the Goal writes them, are closed (table above). The REWORK is for the variants and the new class in findings 1–3, and for the dead check in finding 4. The P judgement (QUEUE line 21) that the card "only ADDS checks" holds: nothing the base refused is now allowed. It is the claim that B2 and B6 are *closed* that does not.
- Gate scratch, including the probe fixtures (`probes/cases/*.sh`, `probes/drive.sh`), the mutant runner and every run's output, is in `~/.cache/nv3-review/gate-A-1a-B-F2/`.
