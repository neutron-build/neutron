Card: C-4b-F2b
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: nv3-C-4-0q1-gate-1 (Claude Code session ab428353-890d-476e-9c8e-ca4607f732a4, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code)
Date: 2026-12-26
Gate-exit: GATE EXIT=0
Commit: e94b07c65eaa2c6262ea010d749656cf5ade04ba
Mutants: the card's 59, all run again on this tip: 58 caught, 1 (ROOT-STEP) loops until the time limit of 100 s; of the gate 12: 4 caught, 8 survive (G-LCM-ONCE: a missing test, F1; the other 7 change no answer that I found, section 6)
Followups: C-4b-F2b-F1

I found no wrong value. Risk tier F. Evidence: `~/.cache/nv3-review/gate-C-4b-F2b/`. Mutants, my Rust tests and the official check ran on test machines; everything against a live 17.11 and wasm32 ran on the laptop.

## 1. Digits, scale and errors (point 1)
- **80,101 answers of 17.11 to questions of my own** (`gen.py`, seeds 31 and 32; `gate_num.rs`), 5,196 of them errors, compared as text with no tolerance: **0 differ.** power 38,049, exp 5,920, ln 5,988, sqrt 6,049, log of one 6,040, log of two 6,021, hash_numeric 3,011, gcd 1,247, lcm 1,192, factorial 1,205, width_bucket 2,373, hash_numeric_extended 3,006.
- **3,109 statements more over the special values** (`wb.sql`): width_bucket of 8 x 8 x 8 values and bounds with a count of -1, 0 and 4; power, log, gcd and lcm of 19 x 19; the functions of one argument. NaN, both infinities, 0, 0.00, whole, odd, negative and broken exponents. All the same.
- **SQL over tables** (`fsql.py`, seeds 9191 and 9292): 6,474 statements, 6,198 the same, no other rows. The 276 others: refused by name (0A000), functions that are not built (42883), forms of the parser, `numeric || 'x'` (C-4b-F1b-F3), and 16 times `(-8)^(1.0/3)` over no row, where 17.11 folds the constant and raises 2201F: folding is C-3's.
- `random(1.0, 2.0)` and `random(n, m)` answer 0A000 with OID 6341.

## 2. The estimate of a power's length (point 2)
- Of 30,121 whole powers in my data 14,225 lie so near an edge that the code asks its own `log10`. There are 67 bases where glibc's `log10` is not the nearest double, and in 11 powers those bits decide the answer, such as `98466520279.41235 ^ 149` and `495.3535208959171 ^ 59.0`. All are as in 17.11. G-LOG10-NOT-ASKED, which leaves the step out, gives 373 and 409 differences.
- **wasm32:** the 12 tests of `numerics` and my rows of seed 31 and 32 (every power and 12,000 others under 3,000 letters, the 11 included) run in node: 0 differ. The platform's own logarithm is only used where 1e-13 to either side gives the same length.

## 3. The comparison tool (point 3)
- **The wider rule for the order of errors** is only reached when both sides raise an error in a statement with groups or a join. It can hide a wrong code between class 22 and the 0A000 of a cast of NaN or infinity; it can never hide a value. I made it print each use: 1 in the 2,358 recorded statements (22003 against "cannot convert infinity to smallint"), 0 in 34,667 of `live`.
- **CASE of untyped literals** only widens "a function without a kernel", which still needs our 0A000 with an OID. It can hide a refusal, never a value. Uses: 0 and 0.
- **`live` of the card**, seeds 551201 and 551202, 20 worlds of 500: 34,667 statements, 0 differences.
- **30 recorded statements** of `C-4b-F2b.txt` (4 of them errors), asked again of a live 17.11 without the harness: all as recorded.

## 4. Cost (point 4)
One run each, optimised at level 1, three at a time on a test machine; 17.11 on the laptop, so the two columns are only a rough comparison.

| | here | 17.11 | memory | cancel heard after |
|---|---|---|---|---|
| gcd of 131,000 and 130,000 digits | 25.7 s | 81.6 s | 446 KiB | 160 µs |
| 1.0001403 ^ 2147483647 | 9.1 s | 5.2 s | 568 KiB | 20 µs |
| gcd of 20,000 and 19,990 digits | 631 ms | 1.7 s | 69 KiB | 31 µs |
| 0.3333 ^ -131073 | 309 ms | 155 ms | 265 KiB | 14 µs |
| factorial(32177) | 151 ms | 1.7 s | 280 KiB | 19 µs |
| exp(5999.…), 16,383 places | 82 ms | 46 ms | 58 KiB | 5 µs |
| sqrt, 147,455 digits | 47 ms | 2.9 ms | 427 KiB | 12 µs |

- The longest call can be cancelled at once, as in 17.11. With an account of half or two thirds of the peak every call that takes more than 2,000 bytes ends with 53200 and gives all back.
- **No loop without an end.** The root's correction adds a positive amount each turn, and by the sizes one turn is enough. The roots of ln are at most 21, the series stop when an item is 0 or too small, the squarings of a power are the exponent's bits. ROOT-STEP loops because it takes the amount away.
- sqrt of a very long number is about 16 times slower than 17.11 in this rough comparison. At 47 ms that is no danger.

## 5. Earlier follow-ups (point 5)
C-4b-F2-F1 is closed: 30 rows, G-LEADING-LIMB is caught by three tests, and the constant assertion on `BETWEEN` is there. C-4b-F2-F2 is closed: 21 names are in the list.

## 6. Mutants of my own
- **G-LCM-ONCE** lets the product of the short form of lcm wrap. No test sees it; my rows do (2 and 3 differ). The code itself is right.
- By reading, the others change no answer: G-LOG10-TEN (the exact way for powers of ten gives what glibc's formula gives), G-LN-ROOT-BOUND and G-LN-POWER-BOUND (exactly 0.9 and 1.1), G-LN-STOPS-EARLY (the items left out lie behind the last digit), G-GUESS-BELOW-0 (a guess one off is put right by the next), G-NEAR-REST (only matters halfway between two doubles after 800 digits), G-BUCKET-SCALE (the other scale already covers it). They also gave 0 differences on my 80,101 rows; that is no proof.

## 7. Follow-up
- **C-4b-F2b-F1, PRE-RELEASE, tests:** rows in `pg17_powers.sql` for lcm of two short numbers whose multiple does not fit the short form, as `lcm(1234567890123456789, 1.000000000000000003)` and `lcm(8133733074995064319, 2.000000000000000003)` (asked of 17.11: both are right here; by calculation the mutant gets both wrong); G-LCM-ONCE must fail on them.

The card's own PRE-RELEASE line (ln and power of short numbers 2 to 4 times slower than 17.11) stays; I did not measure it.

## 8. Acceptance, scope and gate
- On the base the first three lines fail: 9 tests in `numerics`, no `recorded/C-4b-F2b.txt`, no `hash_numeric` in the list. On the tip I ran the tests of these lines, not the lines by the letter.
- Scope: 19 files, all in Touch only. The card's sha256 is e6da9d23….
- fresh-gate.sh run on a test machine by vm-gate, `e94b07c65eaa2c6262ea010d749656cf5ade04ba`, base `5878cda9e9e68b8e8add1924fb3f2d32c98b5a96` (`log/vmgate.out`): test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest and api-surface EXIT=0, enforcement-tests SKIPPED (no scripts/ or tools/ change), `GATE EXIT=0`, `vm-rc=0`; 1866 tests passed, 0 failed, 1 ignored.
- One mutant job got no machine (the day's starts were used up) and one had a fault in my script; neither gave a result, and the third counts.
- UNMEASURED: speed on equal machines; a merge with a newer scaffold.
