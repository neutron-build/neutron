Card: C-4b-F1R
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: Claude Code session a77ee10f-68d2-4197-99b4-0a7ce0cc4c6f, parent thread 45584af2-e651-490e-862c-3402320cffa3 (it gated C-4b-F1 and wrote neither that card nor this one nor their code; it is the author of C-4e-1, the base: section 6)
Date: 2026-12-26
Gate-exit: GATE EXIT=0
Commit: 9a125dce44bdfbe8328cb8b9434a71971a095076
Mutants: the 32 of C-4b-F1, all run again on this tip, the 22 that the author left out among them: 32 caught; the gate's 15 of C-4b-F1: 15 caught, the four that lived there by the new tests (G-NO-CARRIAGE-RETURN, G-RANGE-BEFORE-INVALID -> texts_are_read_as_postgres_does, G-PACE-FORGETS -> a_cancel_is_seen_within_a_long_text, G-ANY-CONST-IS-LITERAL -> t_bind_resolve); the card's own new ones HAVING-DROPPED, COUNT-GREATER -> the_recorded_answers, NULL-IS-NO-CAST-BOUND not run again; of the gate 9 new: H-BOUND-ANY-CONST -> t_bind_resolve, H-INT8LE, H-INT8MI, H-INT84MUL, H-INT84LT, H-INT84GE -> the_recorded_answers, H-EXCUSE-ANY, H-EXCUSE-ANY-CALL -> a_line_excuses_only_what_it_names, H-EXCUSE-AS-BEFORE (gate) -> UNCAUGHT
Followups: C-4b-F1-F2, C-4b-F1-F3

The replay is exact, HAVING over a count is right in all I asked, and the four gaps of C-4b-F1-F1 are closed. No new follow-up; the two named are C-4b-F1's and stay open (its verdict, bae79271, has their text). Risk tier F. Evidence: `~/.cache/nv3-review/gate-C-4b-F1R/`. Tests, mutants and the official check ran on test machines; 17.11 ran on the laptop.

## 1. The replay
- **Source:** each file under `src/` that differs from `95ec4f35` is C-4e-1's file (`45f8a872`), byte for byte, or that of a card below it; each that differs from `45f8a872` is `95ec4f35`'s: `boolean.rs`, `int.rs`, `functions/mod.rs`, `bind/resolve.rs`. No file is a mixture.
- **Tests:** I took the lines that each side added since their common base and looked for them in the tip, in `case`, `grammar`, `intended`, `main`, `engine`, `reduce`, `planted`, `support/mod.rs` and `integers.rs`. None is lost but those that the second commit rewrites on purpose. No line that one side took away is back.
- **What the second commit takes away:** the excuse ` HAVING count(`, and `sum({int4})` as the way to a bigint without a literal, which `grammar.rs` would no longer use, for bigint has literals now.

## 2. HAVING over a count
**5,989 statements of my own** (`pg/set/having.sql`, three tables with NULLs, the ends of the types and one table without a row): 0 to 2 keys, one table or a join of two of all four kinds, by ON or USING; `count`, `count(DISTINCT)`, `sum`, `min`, `max`, `bool_and`, `bool_or`, `every`; `+ - * / % & | #`, unary ones, `mod`, `gcd`, `lcm`, `abs` over them, nested and with int2, int4 and int8 mixed; two aggregates compared, with AND, OR, NOT and IS NULL.

| outcome | statements |
|---|---|
| the same as 17.11: names, types, rows, error | 5,878; 2,483 with a row, 1,641 of them with a HAVING |
| an error of class 22 on both sides, another one | 31 |
| 0A000: a sum of bigint, which is numeric (C-4b-F2) | 67 |
| an error on one side alone | 13 |
| **another value or other rows** | **0** |

The 13: twelve raise here and not in 17.11, one the reverse. All have an AND, or an OR with a constant that is true: 17.11 tests the cheap condition of an AND first and drops the rest of a true OR. That is H1 of `nucleus_sql::plan`, "as written" of `intended.rs`; the planner's cards C-3-x end it.

**`live`, seeds 905001 to 905003 and 93,** 20 worlds of 500: 54,776 statements, 0 differences.

## 3. The rule for untyped literals
It excuses no more than it says.
- **It cannot excuse a value.** `untyped` only serves the line "a function without a kernel": the engine must refuse with 0A000 a function by an OID that has no kernel.
- **What is new:** an operator before the literal, with any number of parentheses and now also the name of a call before them. I counted in `live` the statements that the new rule takes and the old one did not: none of 41,099 in my three seeds, one in seed 93 (`avg(((+ '1') - …))`), refused for float8in.
- **465 statements of that form** against 17.11: 15 functions over `+ - @ ~ % |/` before five literals, and 15 more. 137 are refused, each for a function of float8 (OIDs 214, 221, 230, 316, 1914), 253 are the same; 75 are a syntax error in both with other words (`% '2'`).
- H-EXCUSE-AS-BEFORE, the old rule, lives: no recorded statement needs the new one, as the card says. NIT: the float card makes it needless or records one.

## 4. The four tests of C-4b-F1-F1
Each finds its mutant, in one of the three named tests. `E'\r5\r'` and the three numbers with a letter behind are answered as 17.11 answered my own words at the last gate; so are `int2(true)` and `float8(true)`. C-4b-F1-F1 closes.

## 5. Acceptance on the base
On `45f8a872`: line 1 fails, no test `integers`. Line 2 fails, for neither recording is there (`compare` itself passes, 9). Line 3 fails, `int2(true)` is not in the binder's test (the test itself passes, 2). Line 4 passes there, 14. So it is as the card says.

## 6. Where I would judge my own work
C-4e-1 is mine: `plan/aggregate.rs`, `ops/aggregate.rs`, `aggregates/`, the joins' fix in `plan/join.rs`, and the shapes with groups in the harness. The statements of section 2 run through all of it, and I state what 17.11 answered; but whether HAVING is planned rightly, the 13 of section 2 above all, is for the gate of C-4e-1. H-HAVING-DROPPED and the lines "another error of groups" and "as written" belong there too. What I judge here are the operators over counts and sums, the recording, the generator's new forms and the excuse.

## 7. Gate
- fresh-gate.sh run on a test machine by vm-gate, `9a125dce44bdfbe8328cb8b9434a71971a095076`, base `45f8a8724166164c7fd646690fbafbf4abe3528c` (`log/vmgate.out`): test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest and api-surface EXIT=0, enforcement-tests SKIPPED (no scripts/ or tools/ change), `GATE EXIT=0`, `vm-rc=0`; 1,845 tests passed, 0 failed, 1 ignored.
- Scope: 19 files, all in Touch only. The card's sha256 is 82842ecc….
- UNMEASURED: a merge with the scaffold; HAVING over a sum of bigint or an average (numeric); speed.
