Card: C-4b-F2
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: nv3-C-4-0q1-gate-1 (Claude Code session ab428353-890d-476e-9c8e-ca4607f732a4, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code)
Date: 2026-12-26
Gate-exit: GATE EXIT=0
Commit: de63bc8aca88b11f5437f4e5eef6ef45eb74b6ea
Mutants: the card's 40, all run again on this tip: 40 caught; of the gate 9: 6 caught, 3 survive (G-LEADING-LIMB: a missing test, F1; G-SUM-NO-HEAD and G-DIVIDED-HALF: equal to the code by reading, section 6)
Followups: C-4b-F2-F1, C-4b-F2-F2

I found no wrong value. Risk tier F. Evidence: `~/.cache/nv3-review/gate-C-4b-F2/`. Mutants, my Rust tests and the official check ran on test machines; everything against a live 17.11 ran on the laptop.

## 1. Values (points 1 and 2)
**165,620 answers of 17.11 to questions of my own** (`gen.py`, seeds 1 and 2; `gate_num.rs`), errors with their DETAIL: **0 differ.**

| | answers | errors |
|---|---|---|
| functions, operators, casts | 110,220 | 10,400 |
| texts, 2 in 5 with a type modifier | 25,746 | 14,254 |
| sum, avg, min, max, count of a group | 4,794 | 206 |

- The numbers are made of groups of four digits that are often 0000, 9999, 5000 or 0001; a fifth of the pairs are near each other or differ in display scale only. Quotients are made to come out whole, at a half, or one unit beside. Among them 131,072 nines, 1e131071, 1e-16383, 65,536 nines by 65,537, and roundings to -131,073 and 16,384 places.
- Groups: numeric, int8, int4 and int2 with NULL, NaN, both infinities, sums that pass from the short form to the long one and back, 9e131071 beside 1e-16383.
- Each long result was also looked at for its one form (V5).
- **Division:** 4,551,400 random pairs with limbs of 0, 1, 49999999, 50000000 and 99999999: always a = div(a, b) × b + a % b, and the rest smaller than b.
- **SQL of my own over tables** (`fsql.py`, seeds 4242 and 777): 5,789 statements, 5,607 the same, no other rows. GROUP BY, DISTINCT and joins on 1, 1.0 and 1.00, on numeric with int8, int4, int2 and float8, with the text that is shown compared too. Of the 182 others 105 are refused by name (0A000); 77 are errors here, for functions that are not built, `numeric || 'x'` (C-4b-F1b-F3) and forms of the parser.

**The sum's carries.** The author is right: a value adds at most 99,999,999 to a limb, so an i64 holds 92,233,720,290 of them, and carries are taken every 65,536. The highest limb takes the carries and is never carried itself; it grows by less than one for each value. Starting a state near the limit would only show that an i64 overflows; a constant assertion that ties the two numbers together says more (F1).

## 2. The float text (point 3)
(2^54 - 1) × 5^1075 has 768 digits, (2^25 - 1) × 5^150 has 113: the bound holds. 720 texts at and beside points halfway between two float8 (seed 768), 107 of the 120 points with 768 digits, with up to 900 digits behind them of which the last decides: all as in 17.11. This closes C-4b-F1b-F1. The three tests of C-4b-F1b-F2 are there.

## 3. The comparison tool (point 4)
- `case.rs` now also takes `"numeric"(` as the cast that it is, for the fenced statement only. Nothing else changes.
- `intended.rs` loses two lines and gains none. No other line became wider. "Another error of groups" and "two errors in one row" can now also stand for a wrong class 22 code of numeric, never for a value; that is C-4e-1-F2.
- Where SQL leaves the order of rows open the grammar writes `trim_scale(…)`, so `live` does not see the display scale of a group's key or of a min or max there. My statements and the groups of section 1 did.
- **`live` of the card**, seeds 660121 and 660122, 20 worlds of 500: 32,078 statements, 0 differences.
- **30 recorded statements** of `C-4b-F2.txt` (3 of them errors), asked again of a live 17.11 without the harness: all as recorded.

## 4. What is not built (point 5)
No statement gave a value. By OID and 0A000: `sqrt(n)`, `n ^ 2`, `n ^ m`. `ln exp log log10 pow power factorial stddev variance to_char …` are 42883 "does not exist" in the tests, whose catalog has only the functions named in `pg17_functions.sql`. What a catalog with all of `pg_proc` says is UNMEASURED (F2).

## 5. Cost (point 6)
On a test machine, optimised at level 1, one run each:

| | time | memory | cancel heard after |
|---|---|---|---|
| text of 100,000 digits in | 1 ms | 245 KiB | 3 µs |
| 100,000 hexadecimal digits in | 192 ms | 281 KiB | 12 µs |
| 50,000 × 50,000 digits | 24 ms | 391 KiB | 7 µs |
| 100,000 ÷ 50,000 digits, div, % | 249 to 275 ms | 367 KiB | 49 µs |

- With an account that is too small each of these ends with 53200 and gives everything back; I searched for the least account that is enough.
- The card's limit that a sum looks at the cancel once a batch: 1,024 values of 100,000 digits take 72 ms and 98 KiB. That is no danger; the PRE-RELEASE line can go.

## 6. Mutants
- G-LEADING-LIMB (a highest limb of exactly 10,000 is read as a digit of 10,000) changes the scale of a quotient when both numbers begin so or with 1. No test and none of my first questions has it. 220 quotients of that kind asked of 17.11 afterwards: the code is right.
- G-DIVIDED-HALF drops `guess >= WIDE`: the second test already leaves a guess at most one too great, and that one is taken back. G-SUM-NO-HEAD gives a sum no limb above: the highest one is an i64 and holds what comes.

## 7. Follow-ups
- **C-4b-F2-F1, PRE-RELEASE, tests:** rows in `pg17_numeric.sql` for long quotients whose divisor, dividend or both begin with a limb of exactly 10,000, as `1.0000000000000000000001 / 10000.0000000000000000001`; G-LEADING-LIMB must fail on them. And a constant assertion that `BETWEEN` values of a limb fit an i64 many times over.
- **C-4b-F2-F2, PRE-RELEASE, for C-4b-F2b:** its functions are named in `pg17_functions.sql`, so that the tests see their names bind.

## 8. Acceptance, scope and gate
- On the base the first lines fail: no `tests/numerics.rs`, no `recorded/C-4b-F2.txt`, no `OID 2113` in `exec_plan.rs`. On the tip I ran the tests of these lines, not the lines by the letter.
- Scope: 25 files, all in Touch only. The card's sha256 is 06118e54….
- fresh-gate.sh run on a test machine by vm-gate, `de63bc8aca88b11f5437f4e5eef6ef45eb74b6ea`, base `9dd0db3de3940480b7123de327ab4d0bbc24545a` (`log/vmgate.out`): test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest and api-surface EXIT=0, enforcement-tests SKIPPED (no scripts/ or tools/ change), `GATE EXIT=0`, `vm-rc=0`; 1863 tests passed, 0 failed, 1 ignored.
- UNMEASURED: speed against 17.11; my tests under wasm32; a merge with a newer scaffold.
