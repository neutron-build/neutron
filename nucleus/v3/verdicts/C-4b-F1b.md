Card: C-4b-F1b
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: nv3-C-4-0q1-gate-1 (Claude Code session ab428353-890d-476e-9c8e-ca4607f732a4, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code)
Date: 2026-12-26
Gate-exit: GATE EXIT=0
Commit: a0ce7d5f2892cee027c98555a7126e623fbd7aac
Mutants: the card's 33, all run again on this tip: 33 caught; of the gate 14: 8 caught, 6 survive (G-CALLED, G-HASH-NAN, G-LEAD-ZEROS: missing tests, F2; G-NEAR, G-NEAR-TIE, G-PREFERRED: no input found that tells them apart, section 5)
Followups: C-4b-F1b-F1, C-4b-F1b-F2, C-4b-F1b-F3

One wrong value: some float8 texts of 768 digits or more are read one unit in the last place too low (F1, a change of one number, tried). Everything else that has an answer agrees with 17.11. Evidence: `~/.cache/nv3-review/gate-C-4b-F1b/`. Mutants, my Rust tests and the official check ran on test machines; runs against 17.11 and node ran on the laptop.

## 1. Float values
**57,207 answers of 17.11 to words of my own** (`gen.py`, `gate_float.rs`): 35,080 inputs in both widths (halfway points and their neighbours, denormals, both ends of the range, hexadecimal, no numbers), 18,527 function calls with their errors, and 3,600 values, each written with extra_float_digits -15 to 3. 173 calls with arguments out of range were left out.
- **135 differ, all explained by one fault (F1).** `Number::value` keeps `MOST = 767` digits and puts a 1 for all behind them. But a number halfway between two float8 can have 768 digits, the last a 5. That 5 becomes a 1, so the text falls below the half and is rounded down. The 24 that were printed are all float8 inputs between 1.0e-308 and 1.9e-308, each one unit in the last place too low: exact halves whose even neighbour is above, and texts just above a half.
- Example: the 768 digits `1.03219335137495911…3046875E-308` are 1.0321933513749594e-308 in 17.11 and 1.032193351374959e-308 here. The whole text is in `float.out`.
- **With `MOST = 768` 0 of the 57,207 differ**, and the card's tests pass (mutant G-FIX).
- Texts with up to 2,000 leading zeros, or zeros behind, in both widths: 448 statements, all the same.
- Hashes: in the function calls, with seeds; and hashfloat4, 8 and extended of NaN, -NaN, 0, -0 and the infinities through SQL: all the same.

**Statements of my own over tables** (`fsql.py`; NaN, -0, infinities, ends of the types, NULL): comparisons and arithmetic of mixed widths, casts, join keys, GROUP BY, DISTINCT, aggregates, hashint2, 4 and 8. Of 3,252, 2,268 are the same and 984 are refused by name (0A000: join without an equality, ANY, GREATEST, subqueries, set operations, OIDs 1701, 1742, 1743). No other row and no other error.

## 2. The common type
83,515 statements (`gate_types.rs`): every triple of NULL and 20 types, in every order, in 8 constructs, every pair in 8 more, and 6,000 lists of 4 to 7 with untyped literals. Type or error text:

| | base | tip |
|---|---|---|
| same type | 8,536 | 8,536 |
| same error | 73,001 | 74,648 |
| differ | 1,978 | 331 |

- The 331, by the groups that I read: `=` and `<>` of arrays in IN and NOT IN, which the binder lacks (F3); and lists with the literal `'1'` for a date or time, where 17.11 reads the literal first. The five largest groups are the same on the base; the smaller ones I did not match one by one.
- 101 pairs of EXCEPT give no row in 17.11 and were not compared.

## 3. ceil and floor in the parser
534 statements with ceil, floor, CEIL, Floor, and ceiling and abs beside them: quoted, qualified, with blanks and comments before the parenthesis, as column, alias, table and WITH name, nested, in WHERE, GROUP BY, HAVING, ORDER BY, LIMIT, VALUES, a join. 354 the same, 96 refused by name, 72 with an error on both sides, 12 with an error only here. Compared by program over 89 forms, ceil and floor do as abs does, but for the OID named in a refusal and the columns `ceil` and `floor` that my table has. The 12 are two forms that fail for abs too: `f(VARIADIC x)` and `numeric || 'a'` (F3).

## 4. The harness
- **"two errors in one row of an aggregation"** needs an error of class 22 here and exactly "value out of range: overflow" there, and a sum or avg before another aggregate. It can hide a wrong code of class 22 of ours, never a value and never a refusal. It took 6 and 6 statements.
- **D-11** gives up something: sums and averages of edge values in groups, DISTINCT and joins are no longer compared by `live`; over one table without groups they are. My statements asked grouped sums of NaN, infinities and whole numbers without its rewriting: all that ran are the same.
- **`live` of the card**, seeds 912411 and 77031, 20 worlds of 500: 30,561 statements, 0 differences.

## 5. wasm32 and mutants
- Under node 24 the 7 tests of `floats` and the 5 of `integers` pass on this tip, the last nine rows included. My own `gate_float` fails there, as it does natively, by F1.
- Survivors that show a missing test: G-CALLED (a column named `ceil` without a parenthesis), G-HASH-NAN (the hash of -NaN), G-LEAD-ZEROS (a long text that starts with zeros behind the point). The code is right in all three by my runs against 17.11.
- G-NEAR and G-NEAR-TIE (the lower neighbour of a power of two in the shortest text) change none of my 57,207 answers. G-PREFERRED changes none of the 83,515: a preferred type of these has no way in one direction only.

## 6. Follow-ups
- **C-4b-F1b-F1, FIX-NOW (wrong value):** `MOST` in `functions/float.rs` is 768, with its comment, and the text of section 1 and one just above a half stand in `pg17_float.sql`. The old number must fail on them.
- **C-4b-F1b-F2, PRE-RELEASE, tests:** a column named `ceil` and one named `floor`; hashfloat4 and 8 of `-'NaN'`; a text with more than 767 zeros behind the point.
- **C-4b-F1b-F3, PRE-RELEASE, not of this card:** plain statements get an error that says something untrue in place of 0A000 or rows: `ARRAY[1] = ARRAY[1]`, `NULL IN (NULL::int4[])`, `'a' || 1.5` (42883), `abs(VARIADIC x)` (42601); and `'1'::date` is 22P02 here and 22007 in 17.11.

## 7. Acceptance, scope and gate
- On the base the first lines fail: no test `floats`, no `recorded/C-4b-F1b.txt`, no `ELSE 2::smallint END` in `bind_common.rs`. On the tip I ran the tests of these lines, not the lines by the letter.
- Scope: 22 files, all in Touch only. The card's sha256 is 403eca88….
- fresh-gate.sh run on a test machine by vm-gate, `a0ce7d5f2892cee027c98555a7126e623fbd7aac`, base `a4bc115fef9db2b8ea987db56b21d7cb50c7508a` (`log/vmgate.out`): test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest and api-surface EXIT=0, enforcement-tests SKIPPED (no scripts/ or tools/ change), `GATE EXIT=0`, `vm-rc=0`; 1852 tests passed, 0 failed, 1 ignored.
- UNMEASURED: speed; the order of sum(DISTINCT float); the transcendental functions (0A000, C-4b-F1c); a merge with a newer scaffold.
