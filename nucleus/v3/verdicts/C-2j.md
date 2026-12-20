Card: C-2j
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: nv3-C-2j-gate-1 (Claude Code session 6f31262e-525a-4345-a397-cd41608628da, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor any commit of the branch)
Date: 2026-12-19
Gate-exit: GATE EXIT=0
Commit: 7c4d56899d121c22b5a36328eb8939f59e0eb993
Mutants: 58 -> t_priv_check and t_priv_record, 59 -> t_priv_check and t_priv_record, 60 -> t_priv_check, 61 -> t_priv_check and t_priv_record, 62 -> t_priv_check and t_priv_record, 63 -> t_priv_check and t_priv_record, 64 -> t_priv_check and t_priv_record, 65 -> t_priv_check, 66 -> t_priv_record, 67 -> t_priv_record, 68 -> t_priv_record, 69 -> t_priv_record, 70 -> t_priv_check and t_priv_record, 71 -> t_priv_check and t_priv_record, 72 -> t_priv_check and t_priv_record, 73 -> t_priv_check and t_priv_record, 74 -> t_priv_check and t_priv_record, 75 -> t_priv_check and t_priv_record, 76 -> t_priv_check and t_priv_record, 77 -> t_priv_check and t_priv_record, 78 -> t_priv_check and t_priv_record, 79 -> t_priv_check and t_priv_record, 80 -> t_priv_check and t_priv_record, 81 -> t_priv_check and t_priv_record, 99 -> t_priv_check and t_priv_record, 100 -> t_priv_record, 101 -> t_priv_check and t_priv_record, OWN-MEMBERS -> t_priv_check and t_priv_record, OWN-NEG3 -> t_priv_record, OWN-MEMBERS-STEP4 -> t_priv_check and t_priv_record, OWN-NEG3-STEP4 -> t_priv_check and t_priv_record, OWN-FIX-AMOP -> t_priv_check and t_priv_record, OWN-FIX-NEG -> t_priv_check and t_priv_record, OWN-FIX-AMPROC -> t_priv_check and t_priv_record, OWN-EQ-ARRAY -> t_priv_check and t_priv_record, OWN-IO-ARRAYELEM -> t_priv_check and t_priv_record, OWN-FROM-EQ -> t_priv_check and t_priv_record, OWN-ONE-ENTRY-DROPPED (352 runs) -> 276 caught and 56 equivalent and 11 unreachable and 9 UNCAUGHT (C-2j-F2)
Followups: C-2j-F1, C-2j-F2, C-2j-F3, C-2j-F4, C-2j-F5

## Summary
The card adds tests only, and they are sound. No new row accepts a statement
that PG 17.11 denies. Six `t_priv_record` rows pin an order that differs from
§5.1; the set of functions is right in all six, and no single revoke gives
another outcome. They are kept and listed under C-2j-F1, because the code has
to change first. Nine closure entries can be dropped without any row failing
(C-2j-F2). All seven ESCALATEs are ruled below.

## Gate run
- `fresh-gate.sh` from a `--no-local` shallow clone of scaffold
  `2a461f8140929e3a99e5424715b73945979131ca`, at CPUWeight 10000,
  `CARGO_BUILD_JOBS=4`:
  - `fresh-gate: commit 7c4d56899d121c22b5a36328eb8939f59e0eb993`
  - `fresh-gate: base 2a461f8140929e3a99e5424715b73945979131ca`
  - `fresh-gate: checks passed (5181 files hashed in 1.56 s)`
  - `fresh-gate: 2 file(s) matched through their eol conversion`
  - every STEP `EXIT=0`, `enforcement-tests SKIPPED (no scripts/ or tools/
    change)`, 1308 tests passed and 0 failed, last line `GATE EXIT=0`, rc 0.
- **Trial merge** on 2a461f81 (`git merge-tree --write-tree`): clean, the two
  test files alone. The merged `nucleus-sql` tree is the tip's, b3cbcc22….
- **Scope: ok.** Two files, both in Touch only. The only lines removed are an
  import, a `let` and the two old floors. No existing row changed.
- **Counts:** 939 rows in `t_priv_check` (454 before), 312 in `t_priv_record`
  (228 before), dumped from the running tests; both floors are exact.
- **Acceptance:** no line captures `cargo test`'s stdout. Lines 4 and 5 were
  re-run here as greps and hold.

## Coverage of §5.2
Every backticked statement of §5.2's `r2` and O-8 bullets was compared with the
dumped rows: 278 statements, 4 without a row, and those are the four of
ESCALATE 3. Two old rows, `SELECT d FROM t JOIN u ON true` and
`SELECT 1 FROM t JOIN tv ON true`, lack the revoke the doc gives them
(C-2j-F2).

## PG 17.11
- **All 485 new pairs**, each under its own revoke as `r2`:
  - 310 have the same denial, the sweep's 180 member and 56 negator rows among
    them;
  - 159 are denied here and run on 17.11, each labelled so (§8 O-8): 101
    procedures, 17 eight-element lists, 41 written rows;
  - 16 are bind errors: 17.11 denies 4, runs 6 and gives the same 42883 for 6.
  - None is denied by 17.11 and let through here.
- **The stronger check.** For each of the 370 distinct new statements that bind,
  EXECUTE was revoked on every `pg_catalog` function and granted back only on
  the functions of its record. All 370 run, under the default plan, with merge
  joins forced and with hashing forced (1,110 executions). So no record misses
  a function 17.11 checks under these plans. Control: with nothing granted
  back, 357 are denied; the other 13 are statements whose calls 17.11's plan
  never checks.
- 32 more statements by hand, for the ESCALATEs.

## Mutants
Fresh `git archive` extract per mutant, the crate's artifacts deleted from the
target, both privilege test binaries, two at a time. The pristine run passed.
- **Which mutants the card means.** It says rows "13 to 36 and 99 to 101". In
  C-2h's table the 24 privilege mutants that description fits are rows 58 to
  81 (my reading: the numbers are an older draft's), so 58 to 81 and 99 to 101
  were run: 27 of 27 caught. The table's literal rows 13 to 36 are binder
  mutants that name tests this card does not touch; they were not run.
- **New rows fail under** 58, 59, 61 to 64, 66, 67, 69 to 71 and 73 to 78. For
  60, 65, 68, 72, 79 to 81 and 99 to 101 only rows of C-2h fail.
- **Planted in the closure:** members (OWN-MEMBERS), the `=` member's negators
  (OWN-NEG3) and procedures (76), each alone: caught. The sweep itself catches
  76, and either of the others only when step 4 is dropped as well.
- **Planted in the fixture:** one member, one negator and one procedure row
  removed: the sweep's counts or its skip list fail each time.
- **One closure entry dropped at a time**, for each of the 186 members, 58
  negators and 108 procedures, one build and 352 runs: 276 caught. Of the 76
  survivors, 56 are equivalent (another family holds the same function over
  the same pair), 11 are over `anyarray`, which nothing reaches, and 9 are
  real gaps (C-2j-F2).

## Rulings on the ESCALATEs
**1. F1's second half: a code defect, order only. C-2j-F1.** The worker is
right: in `subquery_side_equality`, an operand over enclosing columns only is
classed 0, like one with no column, so the rule never fires.
- Why the set cannot change: the side's type is an argument type of that same
  `=`, so step 1 adds it, and step 3 then records its equality function.
- Looked for a counterexample with the rule repaired: 1,444 generated
  statements (19 × 19 types, four shapes) and 19 by hand. 243 bind: 198
  identical, 45 in another order, none with another set. All 939
  `t_priv_check` rows still pass.
- What does change is the name in the message when two functions are revoked.
  With `int4eq` and `int4lt` revoked, `SELECT EXISTS (SELECT 1 FROM u WHERE
  u.a = t.c) FROM t` is denied `int4eq` on 17.11, as §5.1's order would give;
  here it is denied `int4lt`. It is denied either way.

**2. The sweep's members: the worker's fact is right; no second statement per
member.** The member rows reach their function through step 4, so a closure
without members passes all 236 member and negator rows. They stay: each is
§5.2's own pair and each is a denial 17.11 gives. What pins the closure is
`t_priv_record`, which compares the whole list in order; it alone catches 143
of the 148 member drops that are caught. The right repair is the nine entries
it misses, not 180 statements: C-2j-F2. The card's sentence that each of the
186 statements kills PRIV-CLOSURE-FAMILY-MEMBER-DROPPED is wrong.

**3. The four 0A000 statements: one code defect, three spec corrections.**
Nothing is let through; all four are refused.
- `i = ANY ('{1,…,9}')`: §3.3 and §4 admit it and 17.11 denies it `hashint4`.
  The binder refuses every unknown operand of ANY and ALL, `= ANY ($1)` and
  `= ANY (NULL)` included, both of which 17.11 runs: C-2j-F3.
- The two `s(arr)` statements and the `extract(…)` one use forms §4 does not
  admit. The doc's pairs change, not the binder: C-2j-F4. Their equivalents
  bind and record `hashint4`: `(VALUES (…)) s WHERE i = ANY (s.column1)` with
  one row (17.11 denies) and with two (17.11 runs), and `length(now()::text)`
  as the ninth element (17.11 runs). C-2j-F2 adds them.

**4. The bind-error rows: right for this binder; the doc is corrected.**
- P18a, P18b, P19a, P19b and G04: array `=` is polymorphic and dropped
  (§8 O-3), so 42883 is what §3.5 gives. §5.2's "fails here with" sentences
  for them are wrong until arrays compare: C-2j-F4. The rows return to the
  doc's outcome with C-2h-F1.
- `ARRAY[…] || ARRAY[…]`: 42883 is right. `||` keeps non-polymorphic
  candidates, so §3.5's 0A000 does not apply; the card was wrong.
- `array_agg(DISTINCT v)`: the row pins a fixture gap. By §3.5 the answer is
  0A000, since both candidates are polymorphic, but the fixture holds no
  `array_agg` row, which §6 asks for: C-2j-F5. The row's comment says so.

**5. `C_ANYARRAY`: no action.** No statement meets that set. C-2h-F1 adds it
with the rows.

**6. The missing counts: no action.** The measured 454 and 228 are right. This
verdict carries the counts.

**7. Interval's families: the fixture is right and §1.2 is wrong.** On 17.11
interval is an input of `in_range` in btree `datetime_ops` (434), `time_ops`
(1996) and `timetz_ops` (2000), not in `integer_ops` or `float_ops`: C-2j-F4.

## The six rows written "as the record gives"
Each against §5.1:
- `max(v || 'x') … GROUP BY v`: right. §5.1 fixes no order between a call and
  its argument, and the record puts the call first throughout. The card's
  table was wrong.
- `tx ~ 'a'`: right. Step 4 adds `textregexne`. The card was wrong.
- `… WHERE f AND f IS NOT NULL`: right. `OFFSET 0` calls `int8(integer)`. The
  card was wrong.
- `WHERE EXISTS (… u.a = t.c)`: the set and the leading bool are right; the
  place of `int4eq` is not §5.1's. C-2j-F1.
- `c = ALL (SELECT a FROM u)`: the set is right; the place of `int4eq` is not,
  as §5.1 names IN, NOT IN, `= ANY` and `= SOME`. Known as C-2h-F2.
- `GROUP BY 'x'::text` alone: right. There is no `int4eq` to record.

Why the two wrong orders are not a REWORK cause: the code produces them, a
tests-only card cannot change it, the card told the worker to write and report
them, and the comments say so. Removing the rows would lose a right set.

## Follow-ups
- **C-2j-F1 (src/priv.rs; order only).** Make F1's second half fire as C-2h's
  D-8 says: one operand over the subquery's own columns only, the other over
  enclosing columns only. One card with C-2h-F2. It changes these rows:
  - `int4eq` right after `int48eq` in five: `SELECT b IN (SELECT d FROM u WHERE
    u.a = t.c) FROM t`, the WHERE EXISTS and WHERE NOT EXISTS rows, and the two
    EXISTS … HAVING rows;
  - `SELECT c = ALL (SELECT a FROM u) FROM t` becomes
    `rec(&[INT84EQ], &[], C_INT8_INT4)`.
- **C-2j-F2 (tests only).** In `t_priv_record`:
  - `WHERE x = y` over interval, time, bytea, uuid and jsonb. The only slice
    row of each is `NOT (x >= y)`, whose own function hides a dropped `>=`
    member (1166, 1105, 1952, 2957, 4042).
  - `WHERE d < d AND n < n` with `n` interval and `d` date, time, timestamp and
    timestamptz: the `in_range` procedures 4133, 4137, 4134 and 4135, which
    17.11 never checks.
  - All nine were run here and catch their drop.

  In `t_priv_check`: the three equivalents of ruling 3, with `hashint4`
  revoked; the two `ON true` rows with their revokes (`int4eq`, and
  `numeric(int4)`); and `covar_pop(DISTINCT i, i)` and
  `regr_slope(DISTINCT i, i)` with `float8eq` revoked.
- **C-2j-F3 (src/bind/expr.rs; a refusal where 17.11 runs).** An unknown
  operand of ANY or ALL (literal, NULL or parameter) takes the array type of
  the operator's right input (PG17 `make_scalar_array_op`). `= ANY ($1)` is a
  form drivers send, so close it before C-5 serves them. Adds §5.2's missing
  pair.
- **C-2j-F4 (spec text, with C-2h-F3 and C-2i-F8).**
  - §1.2: interval's families, as ruling 7.
  - §4: name `column aliases` and `EXTRACT` in the list of forms outside.
  - §5.2 and §8 O-8: replace the two `s(arr)` pairs and the `extract` pair by
    the equivalents above; give P18, P19, G04 and the `||` list their 42883,
    the array of arrays and `ORDER BY` in an aggregate their 0A000, and
    `array_agg(DISTINCT v)` its 0A000.
- **C-2j-F5 (fixture).** Add `array_agg`'s `pg_proc` rows; the row's outcome
  becomes §3.5's 0A000.
- **C-2h-F1 gains** the rows P18a, P18b, P19a, P19b, G04 and T24, the sweep's
  11 `anyarray` skips, and `C_ANYARRAY`.

## Notes
- NIT 1: six tags over `v` (F01 to F03, F05 to F07: "17.11 denies float8eq",
  "17.11 runs") speak of a float8 column. For the statements as written 17.11
  gives the same 42883 as the crate.
- NIT 2: the two EXISTS … HAVING record rows do not say that `int4eq` is
  missing from its place, as the other three do.
- **C-2k needs no change.** None of its rules reaches a new row: the constants
  are casts, the array names carry no typmod, and G04 fails at its operator
  first. C-2l's NIT blocks on the two privilege test files still occur once
  each.
- PG ran through `bench/nbench/bin/nb-podman`, one container at a time.
- Evidence: `~/.cache/nv3-review/gate-C-2j/`: `gate.out` 23d824cd5883…,
  `pg/p1.out` e4e92af94614…, `pg/p2.out` 8acdaa7c92c5…, `pg/p2ctl.out`
  9d43ddd69b46…, `mut/param.tsv` 19db0d743542….
