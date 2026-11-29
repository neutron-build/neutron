Card: A-1a-B-F2
Class: core
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: claude-code session 317e558c-6fe3-477c-97a1-d60ed7d2807f (T3 Code review sub-agent of the orchestrator in T3 thread 45584af2; fourth independent P gate, round 4; this agent wrote neither the card nor its commits)
Date: 2026-11-29
Gate-exit: GATE EXIT=0
Commit: fd8ed78836920b95f0c08c55525af679aff97d75
Mutants: BASELINE self-test 194/0 + xtask unit 46/0; X103 -> 13 self-test cases (B6-TURBOFISH-THEN-PROJECTION … B6-NAME-BOUND-BY-MACRO-COST-STD-ROOT) + 7 unit; X106 -> B6-HEAD-USE-AS-NAME-SHARED, B6-HEAD-ALIAS-SAME-NAME-DECLARED + 1 unit; X105 -> B6-NAME-AFTER-PIECE + 1 unit; X123 -> B6-NAME-BOUND-BY-MACRO-COST-STD-ROOT; X127 -> B6-HEAD-USE-AS-NAME-SHARED; X109 -> B6-CONTROL-FOREIGN-IMPORT + 1 unit; own: MYM-RULE-M-OFF -> 13 self-test cases (B6-ITEM-NAME-TO-MACRO-ARGUMENT, B6-NAME-IN-MACRO-*, B6-SIBLING-MACRO-METHOD, …) + 4 unit; MYF-FOREIGN-UNVOUCHED -> B6-CONTROL-TURBOFISH-STDLIB, B6-CONTROL-FOREIGN-RENAMED-ELSEWHERE, B6-CONTROL-FOREIGN-IMPORT + 2 unit
Followups: none

## Gate run

- The scaffold's `fresh-gate.sh` and `git-env.sh` came from GATE-PROMPT step 1's shallow `--no-local` clone: scaffold id 01375173b3ec5f0ade1d0b3148f4d191b77d5be0, with no `EXTRACT FAILED` line.
- It ran once, under `systemd-run --user --scope --quiet -p CPUWeight=10000 --`, with `CARGO_TARGET_DIR=~/.cache/nv3-target/gate-A-1a-B-F2`. stdout and stderr went to `~/.cache/nv3-review/gate-A-1a-B-F2-c4/gate.out` and `gate.err`.
- stderr held only my own `rc=0` line. There was no `FAIL` line and no known load row, so no re-run was needed. `$fg` was removed afterwards.
- Lines, verbatim:
  - `fresh-gate: commit fd8ed78836920b95f0c08c55525af679aff97d75`, `fresh-gate: base 01375173b3ec5f0ade1d0b3148f4d191b77d5be0`, `fresh-gate: checks passed (5092 files hashed in 1.59 s)`, `fresh-gate: 2 file(s) matched through their eol conversion`
  - `STEP test EXIT=0`, `STEP clippy EXIT=0`, `STEP fmt EXIT=0`, `STEP deny EXIT=0`, `STEP wasm32 EXIT=0`, `STEP core-paths-selftest EXIT=0`
  - `gate: enforcement-tests runs: the change touches the tooling: nucleus/v3/scripts/check-api-surface.sh nucleus/v3/scripts/gate.sh nucleus/v3/scripts/test-enforcement.sh`, then `STEP enforcement-tests EXIT=0`. GS29, GS30 and "under a cargo that runs nothing the self-test fails; it never passes vacuously" print `ok`.
  - `api-surface: self-test: 194 case(s), 0 failed`, `STEP api-surface-selftest EXIT=0`, `api-surface: no files in scope`, `STEP api-surface EXIT=0`
  - The literal last line is `GATE EXIT=0`.
- Host smoke: the card has no `## Host smoke` section. In the diff, `systemd-run` appears only in the previous verdict's text, and nothing talks to a bus socket.

## Scope and base

- `git diff nucleus/v3-scaffold...fd8ed788 --stat` shows the 7 Touch-only files and `verdicts/A-1a-B-F2.md`, and nothing else.
- The branch still sits on 0894bebc. The scaffold is now at b40c8fc9, 104 commits on, and none of them touches `scripts/`, `xtask/`, `api-allowlist.txt`, `CORE_PATHS` or `Cargo.toml`.
- `git merge-tree --write-tree nucleus/v3-scaffold fd8ed788` exits 0, with tree 5413c097.
- The card (sha256 cb577a63…) is diffed against `A-1a-B-F2.card.pre-r4.md`: +106/−67 lines. The H, M and T and `>::` text matches the code for the shapes it names. Where it misstates the code, that is findings 1 to 3.

## Confirm 1: earlier probes

- I replayed the round-2 gate's 33 probes and the round-3 gate's 19 on fresh fixtures against the real lint of a `git archive fd8ed788` extract (`probes/replay-summary.txt`). The cross-crate probes N1–N3 ran with their `zz-a` helper.
- Every refusal probe is refused, exit 1. The control C1 is clean.
- Every fixture passes `cargo check --workspace` except N14 and N7c, which failed to compile in round 3 too (round 3's summary shows check=101 for both). The card's commit ca6df05f pins N14 in a form that compiles.

## Findings (defects: REWORK)

Every route below meets all of these conditions (`probes/new-summary.txt`):
- `cargo check --workspace` exits 0 and the lint prints `api-surface: 1 file(s) clean`, exit 0;
- the allowlist holds only `nucleus_store::BTree`, plus `::new` where the probe constructs one;
- it needs no dependency, no core-crate change and no other allowlist entry.

The fixtures are in `~/.cache/nv3-review/gate-A-1a-B-F2-c4/probes/cases/`.

1. **Rule H: a generic parameter inherits the proof of the name it shadows.** `Heads` proves names by spelling, crate-wide. A generic parameter shadows any such name inside its scope, and it is not one of the bindings the lint reads.
   - The card's Work and `Heads`' doc say that a generic parameter is never proven. That holds only when its name happens to be unproven elsewhere.
   - `foreign_root` proves a whole path by its head and never consults `others`.
   - G1: `fn g<std: IntoIterator<Item = nucleus_store::BTree>>() -> usize { std::Item::CAP }`
   - G3b: `fn g<core: IntoIterator<Item = BTree>>() -> core::Item { core::Item::open(3) }`, a withheld fn.
   - G7: the same at impl level, `impl<alloc: IntoIterator<Item = BTree>> W<alloc> { … alloc::Item::CAP }`.
   - G2: `use std::thread;` anywhere in the crate, then `fn g<thread: IntoIterator<Item = BTree>>() { thread::Item::CAP }`.
   - G8 needs no lint attribute: `pub struct Item;` and `fn g<Vec: IntoIterator<Item = BTree>>() { Vec::Item::CAP }`. The prelude proves the head and the struct proves the segment.
   - G9: `pub struct Holder; pub struct Item;` and `fn g<Holder: IntoIterator<Item = BTree>>() { Holder::Item::open(2) }`.
   - Remedy, by construction: the type namespace has a closed list of binders. A generic parameter of a `fn`, `impl`, `struct`, `enum`, `union`, `trait` or `type`, including a GAT, is one of them. Read every generic parameter name into `others`, so it is never proven. That applies to the head that `foreign_root` trusts as well: a `std`, `core`, `alloc` or foreign name that the crate also binds is not trusted. A generic parameter written as a macro variable (`<$t: …>`) sets `by_macro`. Add G1, G2, G3b, G7, G8 and G9 as cases.

2. **Rule M: two exemptions are open.** `macro_given` skips a name that is followed by `!`, or preceded by `$`, anywhere in an invocation.
   - M3: `macro_rules! call { ($x:expr, $m:ident !) => { $x.$m() } }` with `call!(t, root_page!)`.
   - M4: `($x:expr, $d:tt $m:ident) => { $x.$m() }` with `call!(t, $ root_page)`.
   - Remedy: in an invocation, `$` exempts nothing, because a metavariable exists only in a rule. `!` exempts a name only when a delimiter follows it, as in a nested call `name!(…)`, whose own rules M then judges. Add M3 and M4 as cases.

3. **The card states no adversary model.** The brief says the card records one. It does not: there is no statement of who standard-tier code is assumed to be and what is reviewed. Notes lists the open shapes (a) to (c), and nothing says why they are acceptable.
   - Shape (a) is honest. A dependency that is not a workspace package and that itself depends on a core crate can only come from a published core crate or a `[patch]` in the root manifest. Both are reviewed acts.
   - Shape (b) is honest (O1, O2). It needs a re-export in a core crate and a module entry, and both are reviewed.
   - Under the model the brief gives (good-faith but careless standard-tier code, with dependencies and allowlist entries reviewed), findings 1 and 2 are not excused. They need neither.
   - The card must write that model down, beside (a) to (c).

## Confirm 4: costs, measured on this tip

- **The scaffold.**
  - On the merged tree (5413c097, with `nucleus-sql`) and the empty allowlist: `api-surface: 29 file(s) clean`, exit 0.
  - With `nucleus_store::tree::BTree` listed: 52 refusals, 50 of them the method form. Two are Rule H's, at `tests/bind_reuse.rs:15` and `tests/priv_check.rs:22`, on `use nucleus_sql::{…, privileges::check}`, because `src/lib.rs:61` writes `pub use r#priv as privileges;`.
  - Under `nucleus_store` and `nucleus_env` together: 644 refusals, 640 of them the method form and 4 Rule H's (the same two lines, against two types).
  - The card measures `nucleus-sql` only with the empty allowlist. NIT: add this figure.
- **`nucleus-wire`** (958b4414, on the merged tree):
  - empty allowlist: 14 files clean;
  - `tree::BTree` listed: 31 refusals, all of them the method form;
  - `nucleus_store` listed: 238 refusals, all of them the method form.
  - No `Vec::<…>::new()` is refused. Confirmed.
- **The cost file** (sha256 d573e790…), re-run with a copy of `cost/cost.sh` (only `W` changed):
  - as the crate it comes from: 1,239 refusals (1,204 method form, 19 short form, 3 a listed type's name handed to a macro, 13 a name given to a crate macro) and 248 (243, 0, 3, 2);
  - as the plain fixture: 4,331 and 408.
  - It matches the card. The timings were taken at a host load of about 20 and are not checked.
- **Judgement on H's cost.** A name bound by `type` or `use … as` is never proven, so `StdArc::<u8>::new` is refused, and so is `privileges::check` above. The cost is real but small: 2 lines of 29 files in `nucleus-sql`, none in `nucleus-wire`, and 0 rows on the cost file. The fix is local (use the original name, or list the item). That is acceptable for standard-tier crates.

## Confirm 5: mutants

Each mutant ran on a fresh `git archive | tar -x -m` extract (with `nucleus/v2`) through the real self-test and `cargo test -p xtask`. The extracts are deleted.
- X103, X106, X105, X123, X127 and X109 each fail exactly the cases the card lists, all of them caught.
- My two own mutants are caught too: Rule M off, and `foreign` dropped from `vouches`.
- No mutant is UNCAUGHT. The self-test does not cover findings 1 and 2, because no case exercises those shapes.

## Closure judgement

The classes can be closed by construction with a syntactic lint, and each closure is short.
- **Rule H's soundness argument** has to be: the lint knows every way a name can be bound in the type namespace, and treats any name bound in an unprovable way as unproven, crate-wide and fail-closed. Rust's list of such binders is finite: items, `use`/`extern crate`, generic parameters, and associated types (reached only through `Self` or a qualified path, which are already judged). This card covers all of them except generic parameters.
- **Rule M** is closed once its two exemptions are confined to the places where they mean something.

After those fixes I found no further shape, and none should be expected. A new route would have to bind a name in the type namespace some way other than those listed, and rustc has no other way. The card should state that enumeration, and the self-test should pin it.

## Notes

- NIT: the card's cost section omits `nucleus-sql`'s cost with a type listed (Confirm 4).
- Shapes that did not get through (refused, `cargo check` 0):
  - G3, G4, G5 (`mod std` in a block) and G6 (`mod std` at the root);
  - M1 (a macro made by a macro, with a `$d` escape) and M2 (a crate macro inside a toolchain-style wrapper);
  - T1 and T2.
- M5 was refused too. M6 does not compile, so it is no probe.
- Scratch is in `~/.cache/nv3-review/gate-A-1a-B-F2-c4/`:
  - `probes/` holds the replay, the new shapes and the driver;
  - `mut/` holds the runner and the outputs;
  - `cost/` holds the cost run;
  - `fp/` holds the merged tree and the `nucleus-wire` and `nucleus-sql` runs;
  - `gate.*` is the fresh-gate output.
