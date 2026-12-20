Card: C-2k
Class: core
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: nv3-C-2k-gate-1 (Claude Code session 9a5bfdd8-a737-46f1-9ef8-b0eaf8816236, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor any commit of the branch)
Date: 2026-12-20
Gate-exit: GATE EXIT=0
Commit: a1becb76d6369d0e78dc379936acc941afacfda0
Mutants: 1 FOLD-NON-ASCII -> t_bind_names, 2 OUTER-LEVEL-FIRST -> t_bind_names, 3 USING-AMBIGUOUS -> t_bind_names, 4 ORDER-BY-INPUT-FIRST -> t_bind_names, 5 GROUP-BY-OUTPUT-FIRST -> t_bind_names, 6 PATH-KEEPS-NO-USAGE -> t_bind_names, 7 AGG-LEVEL-WRITTEN -> t_bind_names, 8 NAME-WEAK-CAST-KEPT -> t_bind_names, 9 NAME-CASE-FIXED -> t_bind_names, 10 NAME-SUBQUERY-NONE -> t_bind_names, 11 SAME-NAME-RELATIONS-CONFLICT -> t_bind_names, 12 TABLE-REF-FIRST-WINS -> t_bind_names, 13 SCHEMA-QUALIFIER-IGNORED -> t_bind_names, 14 MERGED-LEFT-ALWAYS -> t_bind_names, 15 MERGED-INNER-CONVERTED -> t_bind_names, 16 MERGED-UNCONVERTED -> t_bind_names, 17 MERGED-NO-COMMON-TYPE -> t_bind_names, 18 MERGED-FULL-ONE-COPY -> t_bind_names, 19 MERGED-TYPMOD-BLIND -> t_bind_names, 20 LITERAL-SKIPS-INT8 -> t_bind_types, 21 UNKNOWN-AT-RUN -> t_bind_types, 22 PARAM-DEFAULT-TEXT -> t_bind_types, 23 IO-CAST-IMPLICIT -> t_bind_types, 24 ASSIGN-AS-IMPLICIT -> t_bind_types, 25 BOOL-CONTEXT-EXPLICIT -> t_bind_types, 26 INPUT-TYPMOD -> t_bind_types, 27 LENGTH-NODE-DROPPED -> t_bind_types, 28 LENGTH-EXPLICIT-LOST -> t_bind_types, 29 ARRAY-LENGTH-COERCION-DROPPED -> t_bind_types, 30 TYPED-NULL-ARRAY-NO-NODE -> t_bind_types, 31 NO-UNKNOWN-EXACT -> t_bind_resolve, 32 NO-PREFERRED-STEP -> t_bind_resolve, 33 NO-STRING-BIAS -> t_bind_resolve, 34 LOOSE-CAST-STEP -> t_bind_resolve, 35 ANY-NOT-ADMITTED -> t_bind_resolve, 36 POLY-NOT-DROPPED -> t_bind_resolve, 37 COMMON-FIRST-WINS -> t_bind_common, 38 CASE-ELSE-LAST -> t_bind_common, 39 COMMON-TYPMOD-DROPPED -> t_bind_common, 40 COMMON-TYPMOD-KNOWN-ONLY -> t_bind_common, 41 VALUES-TYPMOD-FIRST-ROW -> t_bind_common, 42 SILENT-ACCEPT -> t_bind_surface, 43 STAGED-AS-SYNTAX -> t_bind_surface, 44 PATH-NOT-REBOUND -> t_bind_reuse, 45 USAGE-NOT-REBOUND -> t_bind_reuse, 46 OPERATOR-BOUND-OFF -> t_bind_limits, 47 DEPTH-COUNTS-TOTAL -> t_bind_limits, 48 DEPTH-ADDS-AT-ENTRY -> t_bind_limits, 49 BRACKETS-UNCOUNTED -> t_bind_limits, 50 WORDS-ANDOR-ONLY -> t_bind_limits, 51 GROUPS-SUMMED -> t_bind_limits, 52 CASE-NOT-SPLIT -> t_bind_limits, 53 NEST-LIMIT-RAISED -> t_bind_limits, 54 STRICT-DIALECT-OFF -> t_bind_limits, 55 SPINE-RECURSIVE -> t_bind_limits, 56 OR-NOT-FLATTENED -> t_bind_limits, 57 MERGED-COPIED -> t_bind_limits, 58 ORDER-BY-CONSTANT-EXPRESSION -> t_bind_names, 59 ORDER-BY-POSITION-UNSIGNED -> t_bind_names, 60 ORDER-BY-CONSTANT-OVER-SETOP -> t_bind_names, 61 GROUP-BY-CONSTANT-EXPRESSION -> t_bind_names, 62 GROUP-BY-POSITION-UNSIGNED -> t_bind_names, 63 LIMIT-STACKED -> t_bind_names, 64 OFFSET-STACKED -> t_bind_names, 65 FETCH-NOT-A-LIMIT -> t_bind_names, 66 AGG-RETURNING-ALLOWED -> t_bind_surface, 67 MERGED-REFERENCE-UNADJUSTED -> t_bind_names, 68 MERGED-REFERENCE-UNGROUPED-UNTESTED -> t_bind_names, 69 MERGED-REFERENCE-KEEPS-ATTNO -> t_bind_names, 70 ARRAY-CAST-NAMES-ARRAYS -> t_bind_types, 71 COMMON-42804-NAMES-TYPMOD -> t_bind_types, 72 FORMAT-TYPE-ARRAY-TYPMOD-DROPPED -> t_bind_types, 73 TYPEMOD-NAMES-ELEMENT-NOT-WRITTEN -> t_bind_types, 74 TYPE-CROSS-DB-QUOTED -> t_bind_types, 75 TYPE-KEYWORD-CALL-CAST -> t_bind_resolve, 76 TYPE-KEYWORD-CALL-QUOTED-TOO -> t_bind_resolve, 77 INTERVAL-PAREN-AS-VALUE -> t_bind_resolve, 78 ARRAY-SUBQUERY-MISNAMED -> t_bind_surface, O1 REF-COALESCE-SIDES-SWAPPED -> t_bind_limits and t_bind_names, O2 GROUP-WALK-RIGHT-ONLY -> UNCAUGHT, O3 GROUP-WALK-STOPS-AT-INNER-REFERENCE -> UNCAUGHT, O4 REFERENCE-NO-LEVEL -> UNCAUGHT, O5 REFERENCE-ATTNO-FIRST-COLUMN -> UNCAUGHT, O6 EXPAND-REFERENCE-KEEPS-ATTNO -> UNCAUGHT, O7 GROUP-BY-FLOAT-NAMES-ORDER-BY -> t_bind_names, O8 SUBQUERY-CLAUSE-INHERITED -> t_bind_surface, O9 OUTPUT-CLAUSE-NOT-RESTORED -> UNCAUGHT, O10 SECOND-CLAUSE-ONE-LEVEL -> UNCAUGHT, O11 ORDER-BY-CONFLICT-NOT-FIRST -> t_bind_names, O12 BARE-CONSTANT-NO-BOOLEAN -> t_bind_names, O13 BARE-CONSTANT-NO-PARENS -> UNCAUGHT, O14 COMMON-STEP5-NAMES-TYPMOD -> UNCAUGHT, O15 TYPE-KEYWORD-CASE-SENSITIVE -> UNCAUGHT, O16 ARRAY-SUBQUERY-QUOTED-TOO -> UNCAUGHT, O17 GROUP-WALK-INNER-BY-NAME-ONLY -> UNCAUGHT, O18 OFFSET-READ-AS-LIMIT -> t_bind_names
Followups: C-2k-F1, C-2k-F2, C-2k-F3, C-2k-F4, C-2k-F5, C-2k-F6

## Summary
The gate is green, the scope is clean and the privilege record is unchanged.
The card still cannot merge: it refuses statements that the base binds and
that PG 17.11 runs, the commonest being a chain of two USING joins grouped by
the merged column. Five defects, R1 to R5. Three follow the card's own text
(D-1's output-column bullet, D-2's sign rule, D-3's order), so the worker is
not at fault for them; the rulings below override the card there. Works 4 to 7
are sound.

## REWORK: the defects
**R1. A chain of USING or NATURAL joins refuses valid GROUP BY, HAVING,
ORDER BY and DISTINCT (regression).** `bind_select_inner` pushes a join
reference into `group_columns` unresolved, and `check_ungrouped` and
DISTINCT's `same_as` compare it with a table's column as two different things.
19 of the statements run here bind at the base and on 17.11 and fail at the
tip, with 42803 or, for DISTINCT, 42P10. Over
`FROM t JOIN u USING (a) JOIN u u2 USING (a)`:
- `SELECT t.a … GROUP BY a`; the same with LEFT JOINs and `count(*)`; with
  NATURAL JOIN; with a third join;
- `SELECT t.a + 1 … GROUP BY a`, `… GROUP BY a + 1`, and
  `SELECT a + 1 … GROUP BY t.a + 1`;
- `SELECT a … GROUP BY a HAVING t.a > 0`, `… GROUP BY a ORDER BY t.a`,
  `… GROUP BY 1 ORDER BY t.a`;
- `SELECT (SELECT t.a) … GROUP BY a`; `SELECT a::text … GROUP BY t.a::text`;
- `SELECT DISTINCT t.a AS x … ORDER BY a`, `SELECT DISTINCT a … ORDER BY t.a`,
  `SELECT DISTINCT t.a + 1 … ORDER BY a + 1`.

And over other chains:
- `SELECT COALESCE(t.a, u.a) FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a) GROUP BY a`,
  and `SELECT a … GROUP BY COALESCE(t.a, u.a)` over the same FROM;
- `SELECT v.a FROM t JOIN (SELECT a::int8 AS a FROM u) v USING (a) JOIN u u2 USING (a) GROUP BY a`;
- `SELECT t.a FROM u u2 RIGHT JOIN (t JOIN u USING (a)) USING (a) GROUP BY a`.

What PG does, and what the rework must reproduce:
- An input join's merged column that is one unconverted plain column **is** that
  table's column wherever it is read. Only a merged column that is a COALESCE,
  a conversion or a relabelling is a reference to the join's entry. Resolved
  once, when the join is bound, this stays O(n) nodes.
- The grouping check equates a reference with its expansion (PG flattens join
  variables there), so the two FULL JOIN statements bind.
- DISTINCT does **not**:
  `SELECT DISTINCT a FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a) ORDER BY COALESCE(t.a, u.a)`
  is 42P10 on 17.11. The tip is right there and the base was wrong. Keep it.

**R2. An output column over such a chain loses its table (regression).**
`SELECT a FROM t JOIN u USING (a) JOIN u u2 USING (a)`, its LEFT and RIGHT
forms and `SELECT *` send `t`'s OID and column 1 in 17.11's RowDescription
(read on the wire) and did at the base; the tip gives none. A FULL JOIN's
column has none in all three. This is D-1's bullet "An output column of a
reference has neither a relation nor an attribute number", which is right only
for a merged column that stays a reference after R1. R1's first rule fixes it.

**R3. `bare_constant` reads through a sign.** PG folds a sign into a number and
nothing else; over a string, NULL or a boolean it is an operator. 19 statements
differ from 17.11 at the tip; the base agreed on all 19:
- `SELECT a FROM t ORDER BY +'1'`, `… ORDER BY +NULL`, `… GROUP BY a, +'1'`,
  `… GROUP BY a, +NULL`, `VALUES (1) ORDER BY +'1'`, `… +NULL`: run on 17.11;
- `-'x'`, `-'1'`, `-NULL`: 42725 `operator is not unique: - unknown`;
- `-true`, `+true`: 42883 `operator does not exist: - boolean`, `… + boolean`;
- `+'x'`: 22P02; over a set operation, `+'1'` and `+NULL`: 0A000.

Read through parentheses only. The doc's "another constant fails" stands.

**R4. The order of LIMIT, OFFSET and ORDER BY conflicts.**
`insertSelectOptions` runs once per query, innermost first, and in each tests
ORDER BY, then OFFSET, then LIMIT. The tip goes outermost first and tests LIMIT
before OFFSET. On 17.11:

| Statement | 17.11 | Tip |
|---|---|---|
| `(SELECT a FROM t LIMIT 1 OFFSET 1) LIMIT 1 OFFSET 1` | OFFSET | LIMIT |
| `((SELECT a FROM t LIMIT 1 OFFSET 1) LIMIT 1) OFFSET 1` | LIMIT | OFFSET |
| `((SELECT a FROM t LIMIT 1 OFFSET 1) OFFSET 1) LIMIT 1` | OFFSET | LIMIT |
| `((SELECT a FROM t ORDER BY a LIMIT 1) ORDER BY a) LIMIT 1` | ORDER BY | LIMIT |
| `(((SELECT a FROM t ORDER BY a) ORDER BY a) LIMIT 1) LIMIT 1` | ORDER BY | LIMIT |

The base gave 17.11's ORDER BY error on the last two. All are 42601. The FETCH
FIRST forms follow the same order.

**R5. Two committed rows in `tests/bind_names.rs` pin a wrong expectation.**
- Line 294, the first statement of R4's table: 17.11 says
  `multiple OFFSET clauses not allowed`.
- Line 884, `SELECT a FROM t FULL JOIN u u0 USING (a) FULL JOIN u u1 USING (a) GROUP BY u1.a`:
  17.11 names `"t.a"`, the row `"u0.a"`. The check meets the right side of any
  expression first, which predates the card: `SELECT a + c FROM t GROUP BY b`
  names `t.a` on 17.11 and `t.c` here. The rework makes `check_ungrouped` walk
  left to right, in the copies and in `args`, and corrects the row. The message
  `subquery uses ungrouped column "t.a" from outer query` is C-2k-F4's.

## Rows the rework adds
All in `tests/bind_names.rs` unless named. Every outcome was read on 17.11.
1. R1: each statement listed there binds; the DISTINCT one is 42P10.
2. R2: relation and attribute number of `SELECT a` over JOIN, LEFT and RIGHT
   chains (`t`, 1) and over a FULL chain (none), and of `SELECT *` over the
   JOIN chain (`t`, 1). To kill O6,
   `SELECT * FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a)`, whose
   first column has neither number.
3. R3: the 19 statements, and the parenthesized constants
   `SELECT a FROM t ORDER BY ('x')`, `… ORDER BY ((NULL))` and
   `… GROUP BY a, ('x')` → 42601. These kill O13.
4. R4: the table's statements, and, to kill O10,
   `((SELECT a FROM t LIMIT 1) OFFSET 1) LIMIT 1` → LIMIT and
   `((SELECT a FROM t OFFSET 1) LIMIT 1) OFFSET 1` → OFFSET.
5. The grouping walk, 42803 each:
   - O2: `SELECT a FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a) GROUP BY u.a` → `"t.a"`;
     with `GROUP BY t.a` → `"u.a"`.
   - O3: `SELECT a FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a) JOIN u u3 USING (a) GROUP BY b` → `"t.a"`.
   - O17: `SELECT a FROM t LEFT JOIN u USING (a) FULL JOIN u u2 USING (a) LEFT JOIN u u3 USING (a) GROUP BY t.a` → `"u2.a"`.
   - O4: `SELECT b, (SELECT count(a) FROM (SELECT 1 AS z) s) FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a)` → `"t.b"`.
6. O5: a `column_refs()` row over a `USING (a, d)` FULL chain, the second
   column's reference carrying its own attribute number.
7. `tests/bind_surface.rs`, O9:
   `INSERT INTO u VALUES (1) RETURNING (SELECT 1), count(a)` → 42803
   `aggregate functions are not allowed in RETURNING`.
8. `tests/bind_resolve.rs`, O15: `SELECT VARCHAR('x')` → 42601
   `syntax error at or near "'x'"`.
9. `tests/bind_types.rs`, O14: `SELECT COALESCE('{1}'::varchar(3)[], '{1}'::int4[])`
   names its types without typmods. Its SQLSTATE here, 42804, is not 17.11's
   42846: label the row with C-2k-F5.
10. C-2i's Q10 pair: `SELECT 'y' FROM t GROUP BY 'y'` → 42601.

## Gate run
- `fresh-gate.sh` from a `--no-local` shallow clone of scaffold
  `4355c3bcbff1047b4213956fa53210a964c8832e`, at CPUWeight 10000,
  `CARGO_BUILD_JOBS=4`, nothing else building:
  - `fresh-gate: commit a1becb76d6369d0e78dc379936acc941afacfda0`
  - `fresh-gate: base 4355c3bcbff1047b4213956fa53210a964c8832e`
  - `fresh-gate: checks passed (5187 files hashed in 1.59 s)`
  - `fresh-gate: 2 file(s) matched through their eol conversion`
  - every STEP `EXIT=0`, `enforcement-tests SKIPPED (no scripts/ or tools/
    change)`, 1310 tests passed, 0 failed, 1 ignored, last line
    `GATE EXIT=0`, rc 0.
- **Trial merge** on 4355c3bc (`git merge-tree --write-tree`): clean.
- **Scope: ok.** 14 files, all in Touch only. No `unsafe`; no new `unwrap`,
  `expect` or `panic!` in `src/`.
- **Acceptance:** no line captures `cargo test`'s stdout.

## Mutants
One fresh extract each, a pristine pass before and after (14 tests pass in both).
- **Card's 78:** all 78 caught, each by the test binary the card names. 55 is
  caught by the stack overflow it is meant to cause. 57 was run apart (ESCALATE 5).
- **The gate's own 18** (every test of the crate run): 6 caught, 12 UNCAUGHT.
  Each survivor was built again and run on 41 statements, with 17.11 beside it:

| Mutant | What it does | Ruling |
|---|---|---|
| O2 GROUP-WALK-RIGHT-ONLY | a COALESCE's left copy goes unchecked | accepts an invalid query; row 5 |
| O3 GROUP-WALK-STOPS-AT-INNER-REFERENCE | the walk stops one join down | accepts an invalid query; row 5 |
| O17 GROUP-WALK-INNER-BY-NAME-ONLY | finds another join's column of that name | accepts an invalid query; row 5 |
| O4 REFERENCE-NO-LEVEL | an outer aggregate is taken for an inner one | accepts an invalid query; row 5 |
| O9 OUTPUT-CLAUSE-NOT-RESTORED | a subquery in RETURNING lets a later aggregate in | accepts an invalid query; row 7 |
| O10 SECOND-CLAUSE-ONE-LEVEL | reads one level of parentheses | accepts an invalid query; row 4 |
| O13 BARE-CONSTANT-NO-PARENS | `('x')` is no constant | accepts an invalid query; row 3 |
| O15 TYPE-KEYWORD-CASE-SENSITIVE | `VARCHAR('x')` binds | accepts an invalid query; row 8 |
| O6 EXPAND-REFERENCE-KEEPS-ATTNO | `SELECT *` gives a column number and no table | row 2 |
| O14 COMMON-STEP5-NAMES-TYPMOD | message text only | row 9 |
| O5 REFERENCE-ATTNO-FIRST-COLUMN | the name still tells references apart; only `own_column` and `column_refs()` read the number | no outcome differs today; row 6 |
| O16 ARRAY-SUBQUERY-QUOTED-TOO | `"array"(SELECT 1)` is a syntax error in the pin before this code | equivalent |

## PG 17.11
530 statement runs (521 distinct), each described and then executed, and 12 more
read on the wire for RowDescription.
- **By-the-rule rows:** all were run. One is wrong, line 294 (R5); the others
  match.
- **Differences at the tip that the card brings** are R1 to R5. The rest are in
  the follow-ups or are documented refusals.

## Privilege record
12,268 generated statements, base against tip: 2 to 5 joins, USING and NATURAL,
nested parentheses, in SELECT, DML and subqueries.
- 10,116 bind on both sides; 2,152 fail with the same error.
- The relation and column sets, the function sets and the outcome of the check
  are identical in all 10,116.
- 1,385 differ in function order only. That is D-10 (i): the conversion's first
  use moves to the enclosing comparison.
- 189 differ in output relation or attribute number only: R2.
- The set held no statement mixing the merged column with a qualified copy under
  GROUP BY, so R1 does not show in it. After the rework, rerun it.

## Cost
The 5,000-join row holds. One cost to close with R1: `check_ungrouped` finds each
step of a chain by scanning `merges`, so a read of the merged column costs the
square of the chain's length. `SELECT a, a, … FROM t LEFT JOIN u u0 USING (a) …
GROUP BY t.a` (debug build, one run each, nothing else running):

| Joins | Reads | Base | Tip |
|---|---|---|---|
| 500 | 400 | 0.14 s | 0.25 s |
| 1,000 | 400 | 0.34 s | 0.79 s |
| 2,000 | 400 | 1.00 s | 2.90 s |
| 1,000 | 800 | 0.39 s | 1.37 s |

R1's first rule removes the walk for these chains. For a FULL chain, look the
merged column up by its index instead of scanning.

## ESCALATE rulings
1. **`GROUP BY 0`: confirmed and fixed.** The base panics at
   `src/bind/query.rs:1188` (also with `SELECT *`, in a subquery, and as a later
   item); the tip gives 42P10 `GROUP BY position 0 is not in select list`, as
   17.11 does. The hunt found two more faults of the kind, both older than the
   card: C-2k-F1 (a panic) and C-2k-F2 (a wrong column).
2. **The worker is right, the card's string is wrong.** 17.11 says
   `timestamp(6) without time zone[]`. D-5 (c) reads so from here on.
3. **Accepted.** C-2i's rework moved the block into `push_output_item`; its text
   occurs once and only its indentation differs.
4. **D-6 stands.** 17.11 answers 42601 to all fourteen statements. D-6 is the
   Goal's and doc §3.5's rule; Limit 2's list omitted it.
5. **Mutant 57.** Caught by `t_bind_limits`, under a 12 GiB cap with no swap. At
   the row's full 5,000 joins, `assert_eq!(counts.coalesces, 5_000)` fails with
   12,502,500 (peak about 5.8 GB, 49 s). For that run the gate's extract skipped
   the test's own `nested` counter, which walks below every COALESCE and is cubic
   under this mutant; the pristine tip passes the same edited test. The test as
   written was also started and was stopped by the gate after about 15 minutes,
   still in that counter, so it has no result of its own. At 500 joins, with every
   count scaled, the test with its counter fails the same assertion, 125,250
   against 500. NIT: have the row assert `coalesces` before it counts `nested`.

## Judgment calls
- **D-3 over the whole chain of parentheses: right.** 17.11 agrees, as for
  `((SELECT a FROM t LIMIT 1) OFFSET 1) LIMIT 1`.
- **Yielding to a pending ORDER BY conflict: right within one query, wrong
  across levels** (R4).
- **SelectList as every subquery's output clause: accepted.** Only
  `bind_output_expr`, `expand` and `output_copy` read it, then
  `aggregate_place`. `priv.rs` reads no clause, so the record cannot change.
- **LIMIT named first: wrong**, 17.11 names OFFSET (R4).
- **The by-the-rule rows:** R5.

## Card C-2l (prepared, not launched)
It needs changes before launch, all after this card merges.
- Its base is the reworked C-2k. Re-check every Old block in `bind_select_inner`,
  `bind_group_by` and `check_ungrouped`, which R1 and R5 rewrite.
- D-4's signature `check_ungrouped(expr, level, keys, group_columns)` must carry
  whatever R1 uses to equate a reference with its expansion.
- "`group_columns` as it is" and "per item as before" must mean R1's resolved
  columns, also for a `SelectItem` key.
- Add a row: `SELECT a FROM t JOIN u USING (a) JOIN u u2 USING (a) GROUP BY 1 ORDER BY t.a` binds.

## Follow-ups
- **C-2k-F1 (DoS; predates the card; before C-5).** A parameter number sizes a
  vector: `param_types.resize` in `src/bind/mod.rs`. `SELECT $9223372036854775807::int4`
  and `SELECT $4611686018427387904::int4` panic with `capacity overflow`, in
  release too, and `$4294967296` allocates about 16 GiB. 17.11 answers 42P02
  to the first two. Bound the number before the vector grows.
- **C-2k-F2 (wrong result; predates the card).** An output column's number is
  `(i + 1) as u16`, and nothing limits the select list. Over a subquery of 65,537
  columns, `SELECT c65537` silently reads the first. 17.11 refuses more than
  1,664 entries: 54011 `target lists can have at most 1664 entries`. Add that limit and drop the unchecked cast.
- **C-2k-F3 (predates the card).** An aggregate of an outer level inside a
  subquery is not tested against the outer clause:
  `DELETE … WHERE`, `UPDATE … SET`, WHERE, GROUP BY, JOIN ON and
  `RETURNING (SELECT count(u.a) FROM t)` bind here; 17.11 gives 42803
  `aggregate functions are not allowed in …`.
- **C-2k-F4 (predates the card).** Grouping and DISTINCT equality where a merged
  column is converted: `SELECT a FROM t LEFT JOIN (SELECT c AS a FROM t) v USING (a) GROUP BY t.a::int8`
  runs on 17.11 and is refused here;
  `SELECT DISTINCT a FROM t FULL JOIN u USING (a) ORDER BY COALESCE(t.a, u.a)`
  binds here and is 42P10 there. Also the message
  `subquery uses ungrouped column "t.a" from outer query`, and the order of
  faults: `SELECT zz FROM t GROUP BY 'x'`, like `… GROUP BY 2`, names the GROUP BY
  item here and column `zz` on 17.11.
- **C-2k-F5 (error codes; predates the card).** A common type with no conversion
  is 42846 `COALESCE could not convert type integer[] to character varying[]` on
  17.11, 42804 here. `numeric(5)` prints as `numeric(5)`, there `numeric(5,0)`.
- **C-2k-F6 (predates the card).** Row-limit forms: `LIMIT ALL` as a second
  LIMIT (the pin drops ALL), WITH TIES without ORDER BY, and SKIP LOCKED with
  WITH TIES are accepted here and 42601 on 17.11.

## Notes
- D-2 closes C-2i's Q7 and Q10: `ORDER BY 'y'` and `GROUP BY 'y'` beside
  `SELECT 'y'` match 17.11.
- For the card that admits array comparison: through a FROM subquery over a
  converted reference, `own_column` would exempt an array that the base did not.
  Unreachable today.
- Evidence: `~/.cache/nv3-review/gate-C-2k/`.
