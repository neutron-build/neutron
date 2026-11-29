Card: A-1a-B-F2
Class: core
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: claude-code session 36832144-32f7-409e-bf14-1e1a0e96618f (T3 Code review sub-agent of the orchestrator in T3 thread 45584af2; third independent P gate, round 3; this agent wrote neither the card nor its commits)
Date: 2026-11-29
Gate-exit: GATE EXIT=0
Commit: eca028e0887877258ddad35992a1252c65baee9b
Mutants: BASELINE self-test 136/0 + xtask unit green; X91 -> B6-ANGLE-GENERIC-ALIAS, B6-ANGLE-IMPORTED-ALIAS, B6-ANGLE-PROJECTION, B6-ANGLE-PROJECTION-CONST, B6-ANGLE-COLLISION + 3 unit; X98 -> B6-MACRO-RENAMED-SELF, -METHOD, -IN-MODULE, -AGAIN, -BY-VARIABLE, B6-RENAME-BY-VARIABLE-PATH + a_macro_of_the_crate_is_not_renamed; X87 -> B6-ITEM-NAME-TO-MACRO-ARGUMENT, B6-METHOD-NAME-TO-MACRO, B6-NAME-TO-CRATE-MACRO, B6-NAME-TO-CRATE-MACRO-IGNORING + 2 unit; X89 -> B6-CONTROL-WITHHELD-NAME-IN-MACRO, B6-CONTROL-TOOLCHAIN-MACROS + 3 unit; X93 -> B6-THROUGH-PROJECTION, -ONCE, B6-THROUGH-TWO-PROJECTIONS + a_withheld_name_past_a_segment_the_lint_cannot_see_is_refused; X100 -> B6-MACRO-RENAMED-AGAIN + a_macro_of_the_crate_is_not_renamed; own: MYA-USE-AS-VARIABLE-ARM-OFF -> B6-MACRO-RENAMED-BY-VARIABLE + a_macro_of_the_crate_is_not_renamed; MYB-THROUGH-VARIABLE-ARM-OFF -> a_withheld_name_past_a_segment_the_lint_cannot_see_is_refused (self-test 136/0: UNCAUGHT by the self-test)
Followups: none

## Gate run

- The scaffold's `fresh-gate.sh` and `git-env.sh` came from GATE-PROMPT step 1's shallow `--no-local` clone. Scaffold id c4bc60139b91a30dc64b83e8952c8a6b78a3127a, no `EXTRACT FAILED`.
- It ran once, under `systemd-run --user --scope --quiet -p CPUWeight=10000 --`, with `CARGO_TARGET_DIR=~/.cache/nv3-target/gate-A-1a-B-F2`. stdout and stderr went to files (`~/.cache/nv3-review/gate-A-1a-B-F2-c3/fg.out`, `fg.err`).
- stderr was empty and the exit was 0. No known load row and no `FAIL` line appeared, so no re-run was needed. `$fg` was removed afterwards.
- Lines, verbatim:
  - `fresh-gate: commit eca028e0887877258ddad35992a1252c65baee9b`, `fresh-gate: base c4bc60139b91a30dc64b83e8952c8a6b78a3127a`, `fresh-gate: checks passed (5092 files hashed in 1.56 s)`, `fresh-gate: 2 file(s) matched through their eol conversion`
  - `STEP test EXIT=0`, `STEP clippy EXIT=0`, `STEP fmt EXIT=0`, `STEP deny EXIT=0`, `STEP wasm32 EXIT=0`, `STEP core-paths-selftest EXIT=0`
  - `gate: enforcement-tests runs: the change touches the tooling: nucleus/v3/scripts/check-api-surface.sh nucleus/v3/scripts/gate.sh nucleus/v3/scripts/test-enforcement.sh`, then `STEP enforcement-tests EXIT=0`. GS29, GS30 and the row "under a cargo that runs nothing the self-test fails; it never passes vacuously" print `ok`.
  - `api-surface: self-test: 136 case(s), 0 failed`, `STEP api-surface-selftest EXIT=0`, `api-surface: no files in scope`, `STEP api-surface EXIT=0`
  - The literal last line is `GATE EXIT=0`.
- Host smoke: the card has no `## Host smoke` section, so there was nothing to run. Nothing in the diff's code calls `systemd-run` or talks to a bus socket. The only hits for `systemd-run` are in the previous verdict's text.

## Scope, base and the card's amendment

- **Scope.** `git diff nucleus/v3-scaffold...eca028e0 --stat` shows the 7 Touch-only files and `verdicts/A-1a-B-F2.md`, and nothing else. Outside `#[cfg(test)]` there is no `unsafe`, `unwrap`, `expect` or `panic!`. The one hit for `unsafe` is the `KEYWORDS` table.
- **Base.** The branch still sits on 0894bebc. The scaffold has moved 45 commits, to c4bc6013. None of them touches `scripts/`, `xtask/`, `api-allowlist.txt`, `CORE_PATHS` or `Cargo.toml` (`git diff --stat 0894bebc nucleus/v3-scaffold -- …` is empty). `git merge-tree --write-tree nucleus/v3-scaffold eca028e0` exits 0, with tree 753c5473.
- **Card diff.** I diffed the card (sha256 49e1a76e…) against `~/.cache/nv3-review/A-1a-B-F2.card.pre-r3.md`.
  - The Goal sentence, Work 1e (the bare-argument rule, replaced) and the four new Work bullets (`>::`, past a segment, core-given names, macro renames) match the code I read. So do Work 7 (the allowlist header), the case list (136, which the baseline run counts), the mutant re-anchorings and judgement calls 18–22.
  - X91, X98, X87, X89, X93 and X100 each fail exactly the self-test cases and unit tests the card lists for them.
  - Card text that misstates the code or the facts is in Findings item 4 and the NITs.

## The previous verdict's findings (7f61d312): the probes replay closed, but two of the three classes stay open

I replayed all 33 of the previous gate's probes (B1–B6, C1, P1–P12b, Q1–Q12). They ran on fresh fixtures through the real lint and xtask of a `git archive eca028e0` extract, using the self-test's own `fx`/`std`/`file`/`allow` helpers (`~/.cache/nv3-review/gate-A-1a-B-F2-c3/probes/summary.txt`).
- `cargo check --workspace` exits 0 on every fixture.
- The base lint prints clean on every fixture.
- The new lint refuses all 32 refusal probes, exit 1. The control C1 stays clean, exit 0.

The previous findings' probes:
- Q3, Q4b and Q11 are refused with "`CAP` follows `>::` …".
- Q6, Q7 and Q12 are refused with "`use go as gg;` renames a macro the crate defines …".
- Q1 is refused with "macro `call!` is given `root_page` … its rules are the crate's own".

Finding 2, the renames, is closed as a class: I found no way past it. A sibling standard crate's `#[macro_export]` macro, called as `zz_a::call!(t, root_page)` (N2) or as `zz_a::go!()` inside an impl for the type (N3), is judged by its rules, because the lint reads every standard crate. So are an alias or re-export in a sibling crate (N1, N1b), a raw identifier (`r#root_page`, N8) and `.root_page` in an argument (N11). Findings 1 and 3 are closed for the shapes that were named, but not for their classes. That is finding 1 and finding 2 below.

## Findings (defects: REWORK)

Each probe below prints `api-surface: dependencies and targets of 1 standard-tier crate(s) checked` and `api-surface: 1 file(s) clean`, exit 0. `cargo check --workspace` exits 0 on each. The base lint is clean on each too, so nothing regresses. None needs a dependency or a core-crate change, so none falls under a disclosed limit. The allowlist is `nucleus_store::BTree`, plus `nucleus_store::BTree::new` where the probe constructs one. The cases are in `~/.cache/nv3-review/gate-A-1a-B-F2-c3/probes/cases-new/`.

1. **The type-identity class (the previous finding 1) is open without `>`.** Judgement call 18 says "a listed type reached under a name the lint cannot see is refused as a class, not shape by shape". It is not:
   - N7b, standard library only, with no trait of the crate: `fn g<T: IntoIterator<Item = nucleus_store::BTree>>() -> usize { T::Item::CAP }`, called as `g::<Option<nucleus_store::BTree>>()`. N7 is the same through the crate's own `trait Same { type Me; } impl<A> Same for A { type Me = A; }` with `T: Same<Me = nucleus_store::BTree>` and `T::Me::CAP`. The shorthand projection `T::Item` has no `>`, its root is a generic parameter, and `Item` is no name the lint binds.
   - N4: `pub type Id<A> = A; impl Ext for Id<nucleus_store::BTree> { fn c() -> usize { let _t = Self::open(7); Self::CAP } }`. The `Self` tracker keys on the impl head's path (`Id`), so the listed name in its generic arguments does not make `Self` the type. Through a bound alias, `type X = Id<nucleus_store::BTree>; impl Ext for X` (N4b), it is refused.

   Remedy, fail-closed by construction. An inherent item is reached only by a path whose prefix is the type. Two-segment paths are covered by `Aliases` and `Self`. What is left is a prefix the lint cannot type. So:
   - (a) a withheld name as the last segment of a path of three or more segments is refused unless every segment before it is a crate root, a module the crate declares, or a name the lint already judges (that covers `T::Item::CAP`, `Self::Me::CAP` and `X::Assoc::open`);
   - (b) inside an impl whose self type is not provably another type, `Self` is treated as the listed type. That holds when the self type's head is a name some crate binds by `type`, or a listed name stands anywhere in it, generic arguments included.

   Add self-test cases for N4, N7 and N7b.

2. **The previous finding 3's class is open through the rule's own exemptions.** Work 1e says "a withheld name is not given as an argument to a macro of the crate at all, whatever its rules look like". The bare-argument scan skips a name preceded by `.`, `::`, `<` or `$`, or followed by `::`, and a matcher can strip a literal prefix or suffix:
   - N5: `macro_rules! call { ($x:expr, x::$m:ident) => { $x.$m() } }` with `call!(t, x::root_page)`;
   - N6: `($x:expr, < $m:ident)` with `call!(t, < root_page)`;
   - N15: `($x:expr, $m:ident :: x)` with `call!(t, root_page::x)`.

   `.root_page` (N11) is refused only because the method form catches it. Remedy, fail-closed by construction: a `macro_rules!` macro can emit an identifier only if it appears in its input or its rules. So refuse every withheld identifier token in a crate macro's arguments, wherever it stands, except a metavariable's own name (`$root_page`). Add cases for N5, N6 and N15.

3. **A listed type and a withheld name joined by a piece a macro hands in (the class of the previous gate's MY6, closed there only for `Self`).**
   - N9: `macro_rules! m { ($a:tt) => { nucleus_store::BTree $a CAP } }` with `m!(::)`.
   - N10b: `macro_rules! m { ($a:tt) => { <nucleus_store::BTree $a :: CAP } }` with `m!(>)`.
   - N10: `<Id<nucleus_store::BTree> $a :: CAP` with `m!(>)`.

   `B6-SELF-HANDED-ON` (`Self $c $f`) refuses the `Self` form. A listed type's own name before a macro variable, and `$a :: CAP` (a path rooted at a macro variable), are not refused. Remedy, fail-closed: in a macro's rules, refuse a withheld name unless the lint judges the whole path to it. That means it follows `.` (the method form), or it follows `::` on a path whose root is a fixed name rather than a macro variable or a handed-on `>`. The listed-type rule that refuses `BTree::$…` must also refuse `BTree $…`. Add cases for N9, N10 and N10b.

4. **The `>::` rule's cost (the key ruling). The cost is real and a sound narrower form exists, so the rule is narrowed.**
   - I checked the `nucleus-wire` claim. With C-1a's crate (958b4414) on the merged tree and `nucleus_store::tree::BTree` listed, the rule refuses **six** `Vec::<…>::new()` paths, not five: `tests/malformed.rs:67, 264, 801, 927` and `tests/startup.rs:203, 374`. With an empty allowlist the crate is clean.
   - Four of the six sit in `assert_eq!(session.charges(), Vec::<u32>::new())`, where the turbofish carries the inference. Dropping it is not a free rewrite.
   - The card's remedy, "the item's entry", does not work. The rule fires while `new` is withheld from **any** listed type, and `new` is on 20 nucleus-store types. Freeing `Vec::<u32>::new()` would mean listing `new` on every listed type that has it, which empties the allowlist's point for `new`.
   - The narrower form is sound. `X::<A…>::item` reaches the listed type's inherent item only when `X<A…>` *is* the type, that is, when the head `X` is an alias. A std type, a crate's struct or enum, or a trait never is.
   - So: keep the rule whole for every qualified path (`<…>::`, which the type-identity class needs). For a turbofish `X::<…>::item`, refuse only when one of these holds:
     - (i) the head `X` is a name that some crate the lint reads binds by `type`, `use … as` or an associated `type`;
     - (ii) the crate has any `type` item whose name is a macro variable, whatever its right side;
     - (iii) `X` is `Self`, or a name of a listed type (the short form already handles that);
     - (iv) the path goes on past `item` (the chain stays).

     The one residual route is an alias brought in by a glob of an external dependency, which needs a dependency and is a disclosed limit. Pin `Vec::<u32>::new()` free, and pin `macro_rules! mk { ($n:ident) => { pub type $n<A> = A; } } mk!(V2);` with `V2::<nucleus_store::BTree>::CAP` refused.
   - Then correct judgement call 18 and Work 1e's cost text: six paths, and what the remedy really is.

My judgement on round 3: the rules still key on surface shapes, namely which tokens are exempt beside an argument, which literal tokens join a path in a rule, and whose name heads an impl. So each round finds the next shape. Remedies 1–3 above are written to close classes by what a syntactic lint can prove (an identifier a macro emits must appear in its input or its rules; a path prefix the lint cannot type is not trusted), not by the shapes found. If a fourth gate still finds compiling routes after them, the orchestrator should take an owner ruling that records the lint's adversary model and accepts the residual routes as disclosed limits, rather than run another chase.

## What is sound

- Nothing the base refused is now allowed.
- The macro-rename class is closed.
- The self-test is a real gate step and its 136 cases pass.
- Every card mutant I planted is caught where the card says.
- The J3 cost figures reproduce exactly with a copy of `cost/cost.sh` (only the output directory changed), run on the gate's file (sha256 d573e790…):
  - 1,234 violations, 1,206 of them the method form, under the two crate-root entries;
  - 248, 245 of them the method form, under `nucleus_store::tree`.

  The timings, 3.27 s and 1.98 s, came at a host load of 33 while the gate ran, so they do not check the card's idle figures.
- No false positives:
  - the merged scaffold tree (753c5473) prints `api-surface: no files in scope`, exit 0;
  - `nucleus-wire` from 958b4414 with the empty allowlist prints `14 file(s) clean`, exit 0;
  - C1 and `B6-CONTROL-TOOLCHAIN-MACROS` keep `assert!`, `assert_eq!`, `debug_assert!`, `vec!`, `println!` and `format!` free.

## Notes

- NIT: the card says `nucleus-wire` writes "five `Vec::<…>::new()` paths"; it writes six (Findings item 4).
- NIT, a self-test gap: MYB turns off the `Me::$…` arm of the chain (`through`'s `} else if x.tok == Tok::Punct('$') {` → `} else if false {`). Work 1's "an item's name passed to a macro through such a segment (`<BTree as Same>::Me::$f`)" is then free, and only the unit test catches it, with the self-test at 136/0. It needs a case.
- NIT: the Base note lists the scaffold's moves up to cd3bdfa6. The scaffold is now at c4bc6013; the trial merge is still clean.
- Gate scratch is in `~/.cache/nv3-review/gate-A-1a-B-F2-c3/`:
  - `probes/` holds the replay (`summary.txt`) and the new shapes (`cases-new/`, `new-summary.txt`, `work/*.out`);
  - `mut/` holds the mutant runner and its outputs (the extracts are deleted);
  - `cost/` holds the cost run, and `fp/` the merged tree with `nucleus-wire` (`fp-new.out` is the listed-type run);
  - `fg.*` is the fresh-gate output.
