Card: C-2k
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: nv3-C-2k-regate-1 (Claude Code session d4b6e86e-5b20-4f77-b34b-c12dd591542c, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor any commit of the branch)
Date: 2026-12-20
Gate-exit: GATE EXIT=0
Commit: f8e17b9e8c458ac5a642d96238379af346b62c43
Mutants: 14 MERGED-LEFT-ALWAYS -> t_bind_names, 16 MERGED-UNCONVERTED -> t_bind_names, 15 MERGED-INNER-CONVERTED -> t_bind_names, 18 MERGED-FULL-ONE-COPY -> t_bind_names, 17 MERGED-NO-COMMON-TYPE -> t_bind_names, 58 ORDER-BY-CONSTANT-EXPRESSION -> t_bind_names, 19 MERGED-TYPMOD-BLIND -> t_bind_names, 61 GROUP-BY-CONSTANT-EXPRESSION -> t_bind_names, 60 ORDER-BY-CONSTANT-OVER-SETOP -> t_bind_names, 67 MERGED-REFERENCE-UNADJUSTED -> t_bind_names, 65 FETCH-NOT-A-LIMIT -> t_bind_names, 69 MERGED-REFERENCE-KEEPS-ATTNO -> t_bind_names, O1 REF-COALESCE-SIDES-SWAPPED -> t_bind_limits and t_bind_names, O12 BARE-CONSTANT-NO-BOOLEAN -> t_bind_names, O2 GROUP-WALK-RIGHT-ONLY -> t_bind_names, O3 GROUP-WALK-STOPS-AT-INNER-REFERENCE -> t_bind_names, O4 REFERENCE-NO-LEVEL -> t_bind_names, O5 REFERENCE-ATTNO-FIRST-COLUMN -> t_bind_names, O10 SECOND-CLAUSE-ONE-LEVEL -> t_bind_names, O17 GROUP-WALK-INNER-BY-NAME-ONLY -> t_bind_names, R1a PLAIN-MERGED-COLUMN-A-REFERENCE-AGAIN -> t_bind_names, R1c DISTINCT-EQUATES-TOO -> t_bind_names, R1b GROUPING-EQUATES-NOTHING -> t_bind_names, R5a ARGUMENTS-RIGHT-TO-LEFT -> t_bind_names, R4b OUTERMOST-QUERY-FIRST -> t_bind_names, 63 LIMIT-STACKED -> t_bind_names, 57 MERGED-COPIED -> t_bind_names, 68 MERGED-REFERENCE-UNGROUPED-UNTESTED -> t_bind_names, 64 OFFSET-STACKED -> t_bind_names, O11 ORDER-BY-CONFLICT-NOT-FIRST -> t_bind_names, O18 OFFSET-READ-AS-LIMIT -> t_bind_names, N2 PLAIN-IGNORES-TYPMOD -> t_bind_names, N1 PLAIN-IGNORES-TYPE -> t_bind_names and t_priv_check and t_priv_record, N4 UNCONVERTED-PASSES-CONVERSIONS -> UNCAUGHT, N3 MERGED-OF-FIRST-ORDINAL -> t_bind_names, N6 GROUPED-SAME-FIRST-CHILD-ONLY -> UNCAUGHT, N5 GROUPED-SAME-KEY-NOT-EXPANDED -> t_bind_names, N7 PART-ARGUMENTS-NOT-MET -> UNCAUGHT, N8 PLAIN-RIGHT-READS-LEFT -> t_bind_names, N9 SECOND-CLAUSE-FORGETS -> t_bind_names, N10 SUBQUERIES-BEFORE-ARGUMENTS-REVERSED -> UNCAUGHT, O6 EXPAND-REFERENCE-KEEPS-ATTNO -> t_bind_names, O13 BARE-CONSTANT-NO-PARENS -> t_bind_names, O15 TYPE-KEYWORD-CASE-SENSITIVE -> t_bind_resolve, O9 OUTPUT-CLAUSE-NOT-RESTORED -> t_bind_surface, O14 COMMON-STEP5-NAMES-TYPMOD -> t_bind_types
Followups: C-2k-F1, C-2k-F2, C-2k-F3, C-2k-F4, C-2k-F5, C-2k-F6, C-2k-F7, C-2k-F8, C-2k-F9

## Summary
A narrow re-gate of the rework `69cabc24..f8e17b9e` (seven commits). R1 to R5
of the first verdict (REWORK on a1becb76d6369d0e78dc379936acc941afacfda0) are
fixed, and all ten row groups are there with 17.11's outcomes. The first
gate's findings on code the rework did not touch stand.

Two things got worse than the base. Neither blocks the merge:
- one shape of GROUP BY over a scalar subquery is refused (C-2k-F7);
- the grouping check costs reads x keys x joins (C-2k-F8, before C-5).

## Gate run
- `fresh-gate.sh` from a `--no-local` shallow clone of scaffold
  `4355c3bcbff1047b4213956fa53210a964c8832e`, CPUWeight 10000,
  `CARGO_BUILD_JOBS=4`:
  - `fresh-gate: commit f8e17b9e8c458ac5a642d96238379af346b62c43`
  - `fresh-gate: base 4355c3bcbff1047b4213956fa53210a964c8832e`
  - `fresh-gate: checks passed (5188 files hashed in 1.56 s)`
  - `fresh-gate: 2 file(s) matched through their eol conversion`
  - every STEP `EXIT=0`, `enforcement-tests SKIPPED (no scripts/ or tools/
    change)`, 1310 tests passed, 0 failed, 1 ignored, last line
    `GATE EXIT=0`, rc 0.
- **Trial merge** on 4355c3bc (`git merge-tree --write-tree`): clean.
- **Scope: ok.** The card's 14 files and this verdict. The rework adds no
  `unsafe`, `unwrap`, `expect` or panic macro under `src/`. Its one new index,
  `merge_start[rte]`, follows the `resize` that covers it.

## Review
- **R1, fixed.** `MergedColumn::plain` is resolved once, at the join, and only
  when the column has the merged type and typmod. RIGHT joins read the right
  copy; a FULL join or a converted copy gives none. DISTINCT still uses
  `Expr::same_as`, as the first verdict requires.
- **R2, fixed** by R1's first rule. A FULL chain still gives neither number.
- **R3 and R4, fixed.** `second_clause` reads the chain from the innermost query.
- **R5, fixed.** The walk is left to right. The two wrong rows are corrected.
- **Rows.** Only those two rows changed. None was weakened or removed.
- **`merge_start` across queries: sound.** `rte` and `merges` only grow, for the
  whole statement, so an index cannot go stale in a nested query.
- **Termination and stack.** Every walk is iterative, and an expansion is one
  node over leaves. Each join's merged column reads disjoint inputs, so the full
  expansion is a tree no larger than the FROM clause: nothing is exponential.
  Chains of 3,000 joins bind or fail in 1.2 s (debug), where the base took 1.8 to 12.6 s.

## PG 17.11
4,713 statements of the gate's own, described on 17.11 and bound at the base,
at a1becb76 and at this tip: random chains of 2 to 5 joins of all four kinds,
nested and converted, under GROUP BY, HAVING, ORDER BY and DISTINCT, and the same
inside subqueries, DML and set operations.
- No statement panics.
- One statement that a1becb76 refused as 17.11 does (42P10) binds again, as at the
  base: `SELECT DISTINCT a AS y, … FROM u x0 FULL JOIN ((SELECT a::int8 AS a, d FROM u) x1 LEFT JOIN u x2 USING (a)) USING (a) ORDER BY COALESCE(x0.a, x1.a)`.
  It is C-2k-F4's DISTINCT over one FULL join: with R1, `x1.a` is a plain column again.
- Two statements that the base got right are refused here, both one shape: C-2k-F7.
- Two statements name another ungrouped column than 17.11, where a1becb76 and
  the base named the right one by the old right-to-left order. Their cause is
  C-2k-F4's: `GROUP BY x0.a::int8` does not group the implicit conversion.
- The other differences are C-2k-F4's, C-2k-F7's, and documented refusals
  (DISTINCT ON, FILTER).

**Privilege record**, rerun on the first gate's 12,268 statements, base against
tip: 10,116 bind on both, 2,152 fail alike. Relations, function sets, outcomes
and outputs are equal; 1,385 differ in function order (D-10 (i)). The 189 output
differences of R2 are gone. Over the new grouped statements the sets are equal
too, but for `ORDER BY -(-1)`, which is now position 1, as on 17.11.

## Mutants
A fresh extract each, with a pristine pass before and after. 46 run: 16 of the
card's and 15 of the first gate's that the rework's diff or new rows reach, 5 of
the worker's, 10 of this gate's own (N1 to N10, against eight test binaries).
- **42 caught.** The re-run part of the worker's table holds. 57, 63, 64, 68,
  O2, O3, O10, O11, O13, O17 and O18 were re-anchored to the rewritten code.
- **57** is now caught by `t_bind_names` in an ordinary run.
- **O16** was not re-run: equivalent, by the first verdict.
- **4 UNCAUGHT.** None is equivalent; the tip is right on every statement below.
  They are follow-up C-2k-F9, not missing required rows: the first verdict did
  not ask for them.

| Mutant | Statement that tells it apart | 17.11 and the tip | Mutant |
|---|---|---|---|
| N4 UNCONVERTED-PASSES-CONVERSIONS | `SELECT COALESCE(t.a, u.a) FROM t FULL JOIN u USING (a) LEFT JOIN (SELECT n AS a FROM tv) w USING (a) LEFT JOIN u u3 USING (a) GROUP BY a` | 42803 `"t.a"` | binds |
| N6 GROUPED-SAME-FIRST-CHILD-ONLY | `SELECT a + 2 FROM t GROUP BY a + 1` | 42803 `"t.a"` | binds |
| N7 PART-ARGUMENTS-NOT-MET | `SELECT a FROM t FULL JOIN (SELECT a::int8 AS a FROM u) v USING (a) LEFT JOIN u u2 USING (a) GROUP BY v.a` | 42803 `"t.a"` | binds |
| N10 SUBQUERY-ROOTS-REVERSED | `SELECT 1 FROM t GROUP BY b HAVING EXISTS (SELECT t.a, t.c)` | 42803 on `"t.a"`; the message form is C-2k-F7's | names `"t.c"` |

(N10's recorded name, SUBQUERIES-BEFORE-ARGUMENTS-REVERSED, is what the harness called it.)

## Cost
Seconds, binding only, nothing else running. "Opt 2" is a release build at
opt-level 2, because nucleus-sql does not build at opt-level 3 within 14 GiB
(QUEUE row SQL-RELBUILD-1; it predates this card).

| Statement | Bytes | Base, opt 2 | Tip, opt 2 | Base, debug | a1becb76, debug | Tip, debug |
|---|---|---|---|---|---|---|
| keys1000 | 40,821 | 0.22 | 3.4 to 3.8 | 0.57 | 1.84 | 12.4 |
| keys2000 | 83,821 | 0.72 | 23.7 to 23.9 | | | |
| plain1000 | 34,925 | 0.16 to 0.18 | 3.6 to 3.8 | 0.47 | 0.28 | 12.0 |
| two400 | 24,648 | 0.20 to 0.26 | 2.8 | 0.66 | 0.16 | 9.8 |

- keysN: one FULL join, then N-1 LEFT joins; N reads of `a`; N keys `t.a + i`.
- plainN: the same chain; N reads of `t.a`; N keys `a`.
- two400: 400 FULL joins `USING (a, d)`; 20 reads of `a`; 401 keys.

**Ruling: a follow-up (C-2k-F8), not rework.**
- The results are right, and the bound is polynomial: reads x keys x joins. Twice
  the statement costs about seven times as much.
- It takes hundreds of joins, keys and reads together to notice: at 250 of each
  a debug build needs 0.3 s.
- Nothing network-facing calls the binder yet. C-2i-F2, which was exponential,
  was a follow-up on the same ground.
- It is still a way to hold a core for 24 s with 84 KB, so it closes before C-5.

## ESCALATE rulings
- **E1: a new follow-up, C-2k-F7, not part of C-2k-F4.** It is wider than the
  report says and needs no join: 17.11 never matches a GROUP BY item that is not
  a plain column inside a subquery. `SELECT (SELECT a + 1) FROM t GROUP BY a + 1`
  is 42803 there and binds here, as at the base.
- **E2:** agreed, O16 is equivalent.
- **E3: accepted.** The re-anchored mutants keep their intent. An earlier row
  failing first is no defect; each required statement separates its mutant.
- **E4: confirmed, with a correction** for card C-2l, below.
- **E5: accepted.** The NIT stays open and optional, the more so now that
  `t_bind_names` catches 57.

## Rulings of the first verdict that still matter
- D-1's output-column bullet holds only for a merged column that stays a
  reference. D-2's sign rule and D-3's order are overridden by R3 and R4.
- D-5 (c) reads `timestamp(6) without time zone[]`, as 17.11 says.
- D-6 stands: doc §3.5's 42601 for all fourteen type-keyword calls.
- D-3 applies over the whole chain of parentheses. SelectList as every
  subquery's output clause is accepted.
- `GROUP BY 0` is 42P10; the base's panic is gone.

## Card C-2l (prepared, not launched)
The first verdict's list holds, corrected here. C-2l is cut from this list, after
this card merges.
1. **Base:** the merge of this card. The prepared card's nine Old blocks each
   occur once at f8e17b9e (`recheck.py`). Re-read its prose on
   `bind_select_inner`, `bind_group_by` and `check_ungrouped` against the tip.
2. **D-4's comparison is wrong as written.** "By `Expr::same_as`, as before"
   must read: by `Binder::is_grouped`, which compares through
   `Binder::grouped_same`. `same_as` there would undo R1 (mutant R1b).
   DISTINCT alone keeps `same_as`.
3. **D-4's signature** is `check_ungrouped(&mut self, expr, level, keys: &[&Expr],
   group_columns)`, and `is_grouped` takes the same `keys`. No further argument
   is needed: what equates a reference with its expansion is in `Binder`
   (`merges`, `merge_start`). The keys borrow from local lists, never from `self`.
4. **`group_columns`** needs no resolving step: a bound key's `Head::Column`
   already is R1's resolved column, for a `SelectItem` key too. A reference's
   entry may stand in the list; it groups no plain column.
5. **Rows.** `SELECT a FROM t JOIN u USING (a) JOIN u u2 USING (a) GROUP BY 1 ORDER BY t.a`
   is already in `tests/bind_names.rs`: keep it passing. Add
   `SELECT a FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a) GROUP BY 1 ORDER BY COALESCE(t.a, u.a)`,
   which binds (17.11 and the tip): a `SelectItem` key equated with its expansion.
6. **C-2l carries C-2k-F9's three rows** (N4, N6, N7), as it rewrites the keys
   that comparison reads.
7. C-2k-F7 and C-2k-F8 are not C-2l's, unless its author's revision takes them in.

## Follow-ups
F1 to F6 are the first verdict's, unchanged but for the note under F4.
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
  (Re-gate: the message form moves to C-2k-F7.)
- **C-2k-F5 (error codes; predates the card).** A common type with no conversion
  is 42846 `COALESCE could not convert type integer[] to character varying[]` on
  17.11, 42804 here. `numeric(5)` prints as `numeric(5)`, there `numeric(5,0)`.
- **C-2k-F6 (predates the card).** Row-limit forms: `LIMIT ALL` as a second
  LIMIT (the pin drops ALL), WITH TIES without ORDER BY, and SKIP LOCKED with
  WITH TIES are accepted here and 42601 on 17.11.
- **C-2k-F7 (new; grouping and subqueries; before C-5).** Three parts.
  (a) Predates the card: inside a subquery, 17.11 matches no GROUP BY item but a
  plain column. `SELECT (SELECT a + 1) FROM t GROUP BY a + 1`,
  `SELECT b FROM t GROUP BY b, COALESCE(a, 0) HAVING EXISTS (SELECT 1 WHERE COALESCE(t.a, 0) > 0)`
  and the report's E1 statements are 42803 there and bind here. The message is
  `subquery uses ungrouped column "t.a" from outer query`.
  (b) Brought by the card's references: a key that is itself a subquery is
  compared with `==`, which reads no reference. Over
  `FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a)`,
  `SELECT (SELECT COALESCE(t.a, u.a) AS x) … GROUP BY (SELECT a AS x)`, and the
  two sides swapped, bind on 17.11 and at the base and are 42803 here. With the
  same text on both sides it binds. It is not rework: it fails closed, and needs
  a subquery without FROM as the key, spelled two ways over a FULL chain.
  (c) Walk order: 17.11 reads a subquery's select list and ORDER BY before its
  WHERE. `SELECT (SELECT 1 FROM u WHERE t.c = 1 ORDER BY t.a) FROM t GROUP BY b`
  names `t.a` there and `t.c` here. Add N10's statement as a row.
- **C-2k-F8 (new; cost; before C-5).** `grouped_same` expands a reference again for
  every key, and `unconverted` walks the chain again each time, so the check
  costs reads x keys x joins. Resolve the end of the unconverted chain once,
  when the join is bound, as `MergedColumn::plain` is, and expand a node and each
  key at most once per check. Bound it by count, never by clock. At keys1000,
  keys2000, plain1000 and two400 the time should return to the base's order.
- **C-2k-F9 (new; test rows; carried by C-2l).** The statements of N4, N6 and N7 in
  the Mutants table, 42803 `"t.a"` each, in `tests/bind_names.rs`.

## Notes
- For the card that admits array comparison: through a FROM subquery over a
  converted reference, `own_column` would exempt an array that the base did not.
  Unreachable today.
- NIT: the `args.is_empty()` arm of `expansion_parts` cannot be reached: a merged
  column that stays a reference always expands to a node with arguments.
- Evidence: `~/.cache/nv3-review/regate-C-2k/`; the first gate's:
  `~/.cache/nv3-review/gate-C-2k/`, its verdict in commit 69cabc24.
