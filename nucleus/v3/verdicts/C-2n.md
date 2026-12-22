Card: C-2n
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: nv3-C-2n-regate-1 (Claude Code session 1a93262f-959f-48ed-9304-d234c2d3cf80, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card, nor any commit of the code, nor the first verdict)
Date: 2026-12-21
Gate-exit: GATE EXIT=0
Commit: 31744c4e56318fcf1ec9aa198ef9a76c79369dca
Mutants: G01 JOIN-ON-COLUMN-NOT-OF-LEVEL -> t_in_list_common, G02 IN-FROM-SUBQUERY-ENTRIES-IGNORED -> t_in_list_common, G04 LEVEL-AGGREGATE-FLAG-LAST-ITEM-ONLY -> t_param_clause_order, G05 INSERT-OUTPUTS-STAY-UNKNOWN -> t_unknown_output, G08 WALK-SUBQUERIES-BEFORE-ARGUMENTS -> t_param_undetermined_node, G10 WALK-FROM-SUBQUERIES-REVERSED -> t_param_undetermined_node, G11 WALK-JOIN-INPUTS-MISSED -> t_param_undetermined_node, G15 CASE-THEN-COERCED-FIRST -> t_case_operand, G16 ARRAY-CAST-TYPMOD-DROPPED -> t_priv_record, G17 NULL-ON-THE-LEFT-DROPPED -> t_distinct_from_array, G23 VALUES-COLUMN-TYPES-FIRST -> t_unknown_output, G24 IN-FIRST-USE-DETERMINED -> t_in_list_common, 11 LIMIT-BEFORE-OFFSET -> t_param_clause_order and t_param_undetermined_node, 18 OUTPUT-TEXT-EARLY -> t_param_clause_order, 19 INSERT-SOURCE-RESOLVED -> t_unknown_output, G07 WALK-LIMIT-BEFORE-OFFSET -> t_param_undetermined_node, G19 PARENTHESES-RESOLVE -> t_unknown_output, R1 QUERY-RS-OF-THE-VERDICT -> t_param_clause_order, R2 LOCKS-BEFORE-OFFSET -> t_param_clause_order, N02 ORDER-BY-OF-THE-INNERMOST-ONLY -> t_bind_surface, N03 SET-LOCK-REFUSED-AFTER-THE-BODY -> t_bind_surface, N04 SET-LOCK-NOT-REFUSED-EARLY -> t_bind_surface, N05 OPERAND-LOCK-NOT-REFUSED -> t_bind_surface, N06 UNKNOWNS-RESOLVED-WITHOUT-PARENTHESES-ONLY -> t_param_clause_order, N07 ONLY-THE-INNERMOST-LIMIT-BOUND -> t_param_clause_order, N08 ONLY-THE-INNERMOST-OFFSET-BOUND -> t_param_clause_order, N09 ONLY-THE-INNERMOST-LOCKS-BOUND -> t_bind_surface, N10 ONLY-THE-FIRST-LOCK-OF-A-QUERY -> t_bind_surface, N11 KEYS-ON-THE-OUTERMOST-QUERY -> t_target_list_limit, N12 OUTER-OUTPUTS-EMPTY -> t_bind_surface, N15 OUTPUT-KEYS-ONLY-WITHOUT-PARENTHESES -> t_bind_surface, N16 ARM-IS-NO-QUERY-OF-ITS-OWN -> t_target_list_limit, N01 ORDER-BY-OF-THE-OUTERMOST-ONLY -> UNCAUGHT, N13 WITH-TIES-DROPPED -> UNCAUGHT, N14 CLAUSES-ON-THE-WRONG-QUERY -> UNCAUGHT
Followups: C-2n-F1, C-2n-F2, C-2n-F3, C-2n-F4, C-2n-F5, C-2n-F6, C-2n-F7, C-2n-F8, C-2n-F9, C-2n-F10, C-2n-F11, C-2n-F12

## Summary
**MERGE-WITH-FOLLOWUPS.** The rework cures the defect wherever nested parentheses
can stand, and changes no answer from right to wrong but which of two faults is
named, in five generated statements. The must-hold as corrected by the first verdict
holds on every statement compared. Three mutants on the rewritten function survive:
rows are missing, the code is right (F12).
**The hunt also found an old and serious hole, not this card's: the surface pass does
not look inside a parenthesized expression, so a WITH, a FILTER, an OVER or a
TABLESAMPLE there is dropped in silence (F9).** It must close before C-5.

**History.** The first gate (session nv3-C-2n-gate-1) judged 17212633 and returned
REWORK in 8dd1a6e7, for one defect (an OFFSET written over parentheses was bound after
the LIMIT inside them) and twelve surviving mutants. 31744c4e is the one commit of the
rework. This gate judged that commit, and ran the first gate's sets again. What the
first gate ruled right on 17212633 and the rework does not touch was not judged again;
it is kept below under its name.

Evidence: `~/.cache/nv3-review/regate-C-2n/` (`nest.py`, `nest2.py`, `lock.py`, `lim.py`,
`s1.py` the statements; `fz/`; `pg/out/` 17.11; `fin.py` the counts; `mutants.log`;
`fresh.out`; `acc.txt`).

## 1. The rework's code
- `bind_query_inner` takes the chain of nested parentheses as one query: the body once,
  ORDER BY, every OFFSET, every LIMIT or FETCH, the unknown outputs, every lock. That is
  17.11's `insertSelectOptions` and `transformSelectStmt`. Every kind of query comes
  through it (statement, FROM, IN, EXISTS, scalar, ANY, INSERT source, operand), so the
  defect is cured in all; the generated sets hold each place, to four levels and nested
  in one another.
- **An operand stays a query of its own.** `(SELECT 1 UNION ALL (SELECT 2 LIMIT (...
  $1 IS NULL))) OFFSET $1` is 42P08 on 17.11 and at the tip. Its target list is checked
  before the next operand binds (N16).
- **The target-list limit (54011, card C-2m):** 494 statements around 1,664 entries, the
  keys over, between and inside the parentheses, against each fault of LIMIT, OFFSET and
  the locks, in 12 places. No answer differs from the one before the rework. 223 are
  54011 on both. Every one that differs from 17.11 is refused by the pinned parser.
- **Flag, locks, record.** On the 26,560 generated statements bound at 17212633 and at
  the tip with one answer, the functions recorded and used are the same in all and the
  relations and locks are the same set in all; 218 have another tree, all with an OFFSET
  over a LIMIT: their range-table entries are now made in 17.11's order. Every Param node
  has its reported type, and every function, column and lock of the tree is in the
  record: 0 violations in every set.

## 2. Against 17.11
| set | statements | 17.11 binds | tip equal | equal at 17212633 | base equal |
|---|---|---|---|---|---|
| nested, four seeds, new | 124,000 | 37,961 | 26,694 | 26,521 | 22,836 |
| locks with OFFSET and LIMIT, new | 9,600 | 112 | 112 | 112 | 104 |
| order.py of the first gate | 3,069 | 1,048 | 1,048 | 1,041 | 1,007 |
| m1, m2, m3 of the first gate | 110,000 | 50,626 | 49,355 | 49,354 | 42,463 |

- **The corrected must-hold: 0 statements break it**, in every set.
- The new sets write many forms the pinned parser or the surface pass refuses: 10,844 of
  the 11,249 that 17.11 binds and the tip refuses. The other 405 are refused at the base
  too, but the one INSERT named below: F7, F9, a scalar VALUES list, and a few of F11 and of C-2l-F3's ambiguous names.
  18 bind with other types, as at the base: 14 are F7, 4 are F9.
- The rework changed 1,344 answers of the nested set: 1,297 are now 17.11's, **81
  wrong accepts are gone, none is new.** Five were 17.11's and are not: in each both
  refuse, and an older refusal (a form not supported, a second ORDER BY that 17.11's
  grammar refuses first) is now met before the fault once named.
- One wrong accept is new against the base, `LIMIT 1 FETCH FIRST 1 ROWS ONLY`: F5, which
  the base refused for a parameter.
- 7 statements bind at the base with other types than 17.11's and are refused at the tip:
  the first gate's six and one more INSERT from a set operation (F7).
- The first gate's hand sets h1, h5 and h6: no answer lost; its three C-2k-F3 stand.

## 3. Mutants
On fresh extracts, the whole crate suite each, a pristine pass before and after, 28 of
28. The first gate's twelve survivors: **12 of 12 caught.** Those that touch the changed
function (11, 18, 19, G07, G19, R1, R2): 7 of 7. This gate's own 16: 13 caught, **3
survive**, none equivalent:
- N01, an ORDER BY inside the parentheses is lost when none is written over them:
  `(SELECT a FROM t ORDER BY zz) LIMIT 1` then binds; 17.11 and the tip are 42703.
- N13, the bound query loses WITH TIES; no test reads the field.
- N14, the clauses of nested queries change places in the bound tree.

The rest of the card's 31 and of the first gate's 25 were caught at 17212633 by the
first gate, and by the implementer at the tip (not run again here).

## 4. Comments, limits, scope, locks
- The three stale comments are corrected and true. NIT: a line of
  `for_each_select_root`'s comment (`statement.rs`) is left over-long.
- Limit 9: every edited comment is one of item 9's three or of a function the item opens.
- Scope: the rework is 6 files, the card 12 with this one, all in Touch only. No `unsafe`,
  `unwrap`, `expect` or `panic!` added in src.
- **The two extra lock changes are right on 17.11.** The locks bind after every OFFSET and
  LIMIT, the innermost first; over a set operation or its operand the innermost clause is
  named. Of the 9,600 lock statements the rework changed 2,596: 2,428 are now 17.11's,
  none was. What still differs is older: 570 with a second LIMIT in an operand, which
  17.11's grammar refuses first and here the lock is named; 60 name FOR SHARE as FOR
  UPDATE (F5); the rest are parser refusals.
- Ruling on the card's words: item 9's "every place such a query can stand" is bounded by
  the pinned parser, which refuses some doubly parenthesized subqueries of an expression
  with a clause after the inner parentheses (42601). They fail closed, as at the base.

## 5. Kept from the first verdict (findings of nv3-C-2n-gate-1)
- **The must-hold, as corrected:** no statement that 17.11 binds, and the base binds with
  17.11's types, is refused at the tip or bound with other types; one the base bound with
  other types may be refused where a refusal older than the card stands in the way.
- New wrong accepts, 31 in its 110,000 and 3 by hand: all but one are C-2k-F3, an outer
  level's aggregate inside a subquery, older than the card and widened by it. One is a
  text array literal through a set operation (F1). The counts are the same here.
- Its record hunt: one function revoked at a time on 17.11, 1,793 statements, 5,776
  denials, no function lost against the base; two denials the record lacks, both the
  element casts of F1. The ruled row of priv_record.rs is right.
- Deviations: a repeated SET column after coercing, and CASE coerced ELSE first, are both
  right; the code of the former differs (42701 for 42601), as at the base. The DETAIL of
  a set operation can name its types in the other order: the card's Trap, no defect.
- GROUP BY without the pre-binding agrees with 17.11 but for C-2k-F3 and C-2l-F3, its cost
  linear.

## Follow-ups
Unchanged: **C-2n-F1** (P, before C-5: the casts of ARRAY[...]::T[] and the record's gap;
the array literal through a set operation), **C-2n-F2** (S, spec text), **C-2n-F3** (S,
`$536870912` is 42P02), **C-2n-F4** (P, the place an aggregate is refused in), **C-2n-F6**
(P, next, before C-5: `v >= 'a'` over a varchar column panics at `resolve.rs:209`),
**C-2n-F8** (S, DISTINCT with GROUP BY 1 and ORDER BY $1).

Changed:
- **C-2n-F5 (P, before C-5).** Its own part: `LIMIT x FETCH FIRST n ROWS ONLY` binds and
  drops x. The implementer's finds LIMIT ALL as a second LIMIT and WITH TIES without the
  query's own ORDER BY **are C-2k-F6 already**; one card for both rows, C-2k-F6 then also
  before C-5. Measured for its third part: SKIP LOCKED with WITH TIES is 42601, but
  `(SELECT ... WITH TIES) FOR UPDATE SKIP LOCKED` binds on 17.11. The messages (`argument
  of FETCH`, FOR SHARE named FOR UPDATE) stay here.
- **C-2n-F7 (P): now before C-5. It does not only fail closed.** A parenthesized VALUES
  list with no clause is a plain VALUES to 17.11, of many rows too. Here `INSERT INTO t(a,
  c) (VALUES (1, $1), (2, 3))` reports `$1` integer where 17.11 gives bigint, and `(VALUES
  (1, 1), ($1, $1))` binds where 17.11 is 42P08. The base does the same.

New, all older than the card:
- **C-2n-F9 (P, before C-5, the first after F6). The surface pass skips every
  parenthesized expression.** `src/surface.rs:669` has `Expr::Nested(_) => {}`, in the file
  since C-2a, so nothing inside is checked, and what the binder does not read is dropped
  in silence. All of these bind at the base and at the tip: `SELECT ((WITH t AS (SELECT
  7::numeric AS a) SELECT a FROM t)) FROM t` (integer, 17.11 numeric: the table is read,
  not the CTE, which is a privilege question as well); `DELETE FROM t WHERE (a IN (SELECT
  a FROM u TABLESAMPLE SYSTEM (0)))`; `SELECT (count(*) FILTER (WHERE a = 1)) FROM t`; and
  `count(*) OVER ()`, `sum(DISTINCT a ORDER BY a)`, `LIKE ... ESCAPE`, DISTINCT ON, ONLY
  and a FROM subquery's column aliases, each in parentheses. Others end in XX000 `no
  statement 18446744073709551615` (`(b COLLATE "C")`, `(substring(b FROM 2))`, `(a IS
  UNKNOWN)`, GROUPING SETS). Without the parentheses each is 0A000. The cure is to push
  the inner expression; the rows are every refusal of the pass, once in parentheses
  (`fz/s1.*`).
- **C-2n-F10 (P, for C-5, or a small card before it). Nested parentheses are one query when
  they run, and the bound tree does not say so.** The tree keeps the OFFSET of `(SELECT a
  FROM t ORDER BY a LIMIT 5) OFFSET 2` on the outer query and the LIMIT on the inner, and
  `SetExpr::Query`'s doc says "a parenthesized query, with its own ORDER BY and LIMIT". Run
  as written that gives 3 rows; 17.11 gives 5 (3 to 7, `pg/out/sem.out`). Either the
  binder gathers the clauses on one query, or the doc and C-5 state the rule: OFFSET
  first, then LIMIT, over the whole chain. A set operation's operand is its own query.
- **C-2n-F11 (P, before C-5).** LIMIT and OFFSET do not see their own query's FROM: `SELECT
  (SELECT a FROM u LIMIT a) FROM t` takes the outer `t.a` and binds; 17.11 is 42P10
  `argument of LIMIT must not contain variables`. At the top level it is 42703 or 42P01
  for the same 42P10. In the same place, and failing closed: `SELECT (SELECT 1 FROM t, u
  JOIN tv ON t.a = 1) FROM t` is 42P01 here, where 17.11 takes the outer `t`.
- **C-2n-F12 (S, tests only, before C-5).** Rows for N01 (`(SELECT a FROM t ORDER BY zz)
  LIMIT 1`, 42703; `(SELECT 1 FROM t ORDER BY $1) OFFSET $1`, 42804 `argument of OFFSET
  must be type bigint, not type text`), N13 (the bound query's `with_ties`) and N14 (which
  query holds the LIMIT and which the OFFSET, in the form F10 decides).

For the queue: D-5 closes C-2i-F5 (the card's OP-1); its row still reads waiting.

## The gate run
`fresh-gate.sh` from the scaffold's tip 834a96f49b9d5f2f1c3e3bef7e34d3694a42687c, commit
31744c4e56318fcf1ec9aa198ef9a76c79369dca, base 834a96f49b9d5f2f1c3e3bef7e34d3694a42687c,
5,209 files hashed: 1,378 tests passed, 0 failed, 1 ignored, last line `GATE EXIT=0`. No
known load row failed. `enforcement-tests` was skipped by the script (no scripts/ or
tools/ change). Acceptance lines 1 to 11 run again on the tip: all pass, the capped
release build in 3.8 s.
