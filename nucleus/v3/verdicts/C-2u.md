Card: C-2u
Class: core
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: C-2u gate (Claude Code session 831760c1-f610-4369-aa93-e5b01cf9fad4, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code)
Date: 2026-12-23
Gate-exit: GATE EXIT=0
Commit: 7cf9b4ad448cff708d89cd37e27833490dbc6134
Mutants: HELD-NOT-DESCENDED -> t_equal_spellings, CASE-OPERAND-READ -> t_equal_spellings, HOLDER-FROM-ABOVE -> t_equal_spellings, FORM-COMPARED -> t_equal_spellings, METHOD-COMPARED -> t_equal_spellings, CALL-IS-NO-CAST -> t_equal_spellings, LENGTH-CALL-UNSEEN -> t_equal_spellings, LENGTH-FLAG-IGNORED -> t_equal_spellings, LENGTH-TYPMOD-IGNORED -> t_equal_spellings, FLATTEN-ANY -> t_operand_reads, FLATTEN-NEVER -> t_operand_reads, PARENTHESES-STOP -> t_operand_reads, NOT-IN-ANY -> t_operand_reads, NOT-IN-OR -> t_operand_reads, ONE-CONSTANT-IS-A-LIST -> t_operand_reads, NOT-IN-SUBQUERY-LOST -> t_operand_reads, DISTINCT-NOT-LOST -> t_operand_reads, CASE-LEAF-COPIED -> t_operand_reads, ELSE-LOST -> t_operand_reads, ARRAY-CAST-AFTER -> t_equal_spellings, TYPMOD-DROPPED-SILENTLY -> t_equal_spellings, TYPMOD-NODE-IMPLICIT -> t_equal_spellings, FETCH-ROW-IS-INT8 -> t_equal_spellings, HASHED-NOT-IN-UNSEEN -> t_priv_record, MERGED-IGNORED -> t_equal_spellings, NEVER-FLATTENED -> t_equal_spellings, FLATTENED-AT-ANY-LEVEL -> t_equal_spellings, CONVERSIONS-UNSEEN -> t_equal_spellings, MERGED-IS-A-CONVERSION -> t_equal_spellings, CONVERSION-OVER-ANY-CELL -> t_equal_spellings, OUTPUT-TYPMOD-IGNORED -> t_equal_spellings, CALL-DROPS-TYPMOD -> t_equal_spellings, VALUES-HAS-COLUMNS -> t_equal_spellings, HELD-FIRST-ANY-PLACE -> t_equal_spellings, FIRST-IGNORED -> UNCAUGHT, JOINED-IGNORED -> UNCAUGHT, LAYERS-UNCOMPARED -> UNCAUGHT, AS-SORTED-ONE-LAYER -> UNCAUGHT, BODY-HASHED -> UNCAUGHT, ALL-OF-ANY-OPERATOR-HASHED -> UNCAUGHT
Followups: C-2u-F4, C-2u-F5

Two defects in the code, each a pair of expressions that binds here and is 42P10 or 42803 on 17.11,
and each with statements that 17.11 and the base both refuse and the tip binds, outside E-1's
exception. The card sets both to zero. All else asked of the tip holds, and each defect has a one
place cause. Evidence: `~/.cache/nv3-review/gate-C-2u/`.

## The rework

**R1. An outer query's column in an IN list in the LIMIT or OFFSET of a set operation.** (the sixth
place of point 2, the same kind as the implementer's repair 5.) Such a clause opens no level here, so
the outer column is taken for one of the list's own query, and the tree is an OR or AND of
comparisons where 17.11 has one array.

    SELECT DISTINCT (SELECT 1 UNION SELECT 2 LIMIT CASE WHEN t.a NOT IN (t.c, 1) THEN 1 ELSE 2 END)
    FROM t ORDER BY (SELECT 1 UNION SELECT 2 LIMIT CASE WHEN t.a <> t.c AND t.a <> 1 THEN 1 ELSE 2 END)

17.11 and the base: 42P10. The tip binds. With `IN (t.c, 1)` beside `= t.c OR = 1` the base binds
too; beside `= ANY (ARRAY[t.c, 1])` 17.11 binds and the tip refuses. The evaluation count is wrong
with the tree: 17.11 calls a volatile operand once for the list and twice for the OR. Seen under
UNION, UNION ALL, INTERSECT and EXCEPT, LIMIT and OFFSET. Set `lv`, 3,600 statements: binds here only
20 at the base, 30 at the tip, 10 of them regressions.
Cause: `bind_in_list` (bind/expr.rs:1216) tests `clause != Clause::Values`; the file's own
`opens_no_level(clause)` names LIMIT and OFFSET as well. With `!opens_no_level(clause)` on an extract:
30 -> 0, the 30 equality refusals gone, the suite passes.

**R2. A typed NULL cast through two typmods.** `NULL::varchar(3)::varchar(4)` is one with
`NULL::varchar(4)` here; 17.11 holds a length coercion for each cast and has two trees. varchar,
numeric, interval and timestamp, alone or under COALESCE, CASE and ARRAY, in DISTINCT with ORDER BY
and in GROUP BY. Set `h1`, 111 statements: binds here only 18 at the base, 7 at the tip, one of them a
regression:

    SELECT DISTINCT ARRAY[v, NULL::varchar(2)::varchar(3)] FROM tv ORDER BY ARRAY[v, NULL]::varchar(3)[]

Cause: `same_type` (bind/coerce.rs:261) gives a NULL constant the target's typmod whatever typmod it
has. That stands for 17.11's one node only over a NULL of typmod -1. With `expr.ty.typmod < 0` added:
7 -> 0, the suite passes. That condition alone is not the repair: the trial then records `varchar` for
`SELECT NULL::varchar(2)::varchar(3) FROM tv`, which 17.11 runs with `varchar` revoked, since it folds
the strict call unchecked. The base and the tip record nothing there, and the repair must not either.

**R3. Rows.** One for each statement above and its reverse, both quantifiers, LIMIT and OFFSET; one
`t_operand_reads` tree for R1; a privilege row for R2; and one for LAYERS-UNCOMPARED (below):
`SELECT DISTINCT v IN (VALUES (v::text)) FROM tv ORDER BY v IN (VALUES (v))`, 42P10 on 17.11 and here.

## The points

**Fresh gate.** Scaffold f2426f789a65b7798a7f60ec70bdea971237111d, `fresh-gate:` commit 7cf9b4ad, base
f2426f78, every step EXIT=0, last line `GATE EXIT=0`. Scope: 12 files, all in Touch only.

**1. The class: no, for R1 and R2.** Elsewhere none binds wrongly.

| Set | Asked | Binds here only, base -> tip | Refused here only, base -> tip | Panics |
|---|---|---|---|---|
| pg, pd, ph, pq, the card's, asked again | 483,960 | 1,907 -> 0 | 7,860 -> 82 | 0 |
| te | 14,182 | 165 -> 0 | 682 -> 0 | 0 |
| k1 to k4 | 408,208 | 0 -> 0 | 48 -> 48 | 0 |
| g1, g2, mine: nested spellings | 290,000 | 3,018 -> 0 | (1) | 0 |
| m1, mine: merged columns | 120,000 | 278 -> 0 | (1) | 0 |
| lv, h1: R1, R2 | 3,711 | 38 -> 37 | (1) | 0 |

(1) Of g2's 1,311 (11,682 at the base) 116 are equality refusals, all with a length coercion written as
a call (C-2u-F2); the rest are constructs the binder lacked before. m1 has three, a FULL join's merged
column in a correlated key (C-2k-F7).
Trees, stricter than any pair: 100,000 statements in SELECT, UPDATE, DELETE, INSERT, RETURNING and ON
CONFLICT compared node by node with 17.11's. What differs is a typed NULL's typmod held without a node
(right but for R2), and a VALUES item's conversion, written in the item here and beside the query
there, which the comparison allows for. 240 more over the clauses that open no level: 15 differ, all
R1. 30,000 statements with `$1` and `$2` first typed by a list, an array, BETWEEN, CASE or a second
use: the same parameter types or the same code in all.

**2. The five places and `Expr.merged`: each right; not complete.** The sixth is R1. R2 is a
seventh, older than the prototype. The typmods of a subquery's output are right as asked.

**3. E-1: as ruled.** 90,000 statements aimed at it: 650 newly bound that 17.11 and the base refuse. In
650 of 650 the key's 17.11 tree is a part of the item inside the subquery, and 17.11 refuses the key
spelled alike. 762 bound before are now refused as there. The 11 regressions of R1 and R2 are of
another kind.

**4. Privileges: never smaller than 17.11's.** Each function revoked alone:

| Place | Compared | Smaller, base -> tip |
|---|---|---|
| queries, DML, RETURNING, ON CONFLICT | 42,621 | 60 -> 0 |
| CHECK constraints | 13,955 | 23 -> 0 |
| defaults | 8,020 | 32 -> 0 |
| generated columns | 4,842 | 8 -> 0 |
| SQL bodies | 4,019 | 9 -> 0 |

Larger where the base was not, 767 rows, no finding: `int8(int4)` for FETCH FIRST ROW, as LIMIT 1 has
at the base; the element casts of `ARRAY[…]::T[]`, now of each element's own type, and calls over a
NULL constant that 17.11 folds. All are §8 O-8's older strictness in a new place.

**5. The changed rows: right.** Asked on 17.11 again: the three ARRAY rows run with `varchar` revoked,
and `ARRAY[v]::varchar(2)[]` beside them is denied; NOT IN of 8 needs `int4ne` alone, of 9 `int4eq`
and `hashint4`; t_bind_types' six are an array of element casts with typmods 6, 6, 6, 196613,
2147418113 and 0; `a IN (c, 1, 2)` is an array and a comparison; the two UNMEASURED rows are 42803
`"t.a"`. None is beyond Work 3's list, none weaker than 17.11.

**6. D-8: the counts hold, R1's form excepted.** The 23 shapes, and 40,000 random nestings over four
rows with a volatile function counted and `/` by zero: counts, values and 22012 agree in every case
17.11 could run. 40,000 more with NULL constants: 17.11 never evaluates more often than the tree.
**Ruling on the wording** (the code is right, C-5 must read it so):
- "a node evaluates each argument once" is too wide: CASE and COALESCE stop as AND and OR do.
- With a NULL constant the tree's count is an upper bound: 17.11's planner folds a strict call over
  one, so an error in the call's other argument (`1/0`) is not raised there either.
- The other way for a constant that fails: 17.11 raises 22012 while planning for `a = 9 OR a = 1/0`,
  `a IN (9, 1/0)`, `coalesce(a, 1/0)` and `CASE WHEN a = 1 THEN 1/0 END`, though no row reaches it. By
  the tree alone it is not raised.

**7. Zero: no, 11 statements** (R1 ten, R2 one). No panic. Of the 2,467,921 saved statements the 504
that change are exactly the card's.

**8. Cost and stack: hold.** 100,000 columns twice 2.48 -> 2.50 s, linear; 20,000 constants 0.24 ->
0.006 s; 4,000 FULL joins 0.91 s both. The worst is lists crossed with keys, all alike to the end:
400 x 400 of 50 columns 1.41 -> 2.58 s, 800 x 800 4.95 -> 10.0 s, 400 x 400 of 200 5.74 -> 11.5 s. It
levels off at twice, with the base's power. Stack: at most +8 KiB release (295) and +32 debug (1,223);
100,000 columns 39 and 151 KiB. The known worst is unchanged: 2,357 KiB release and 8,440 debug, 77 %
and 52 % of `MIN_STACK`.

## Mutants

45 tests passed before and after. The card's 23 are killed. FIRST-IGNORED and JOINED-IGNORED pass as
the card says they may (16 s and 124 s for the three tests in place of 7). The implementer's nine are
killed. Mine, five on the comparison and the record:
- HELD-FIRST-ANY-PLACE: killed.
- LAYERS-UNCOMPARED (`output_column` does not compare the number of conversions): passes the suite and
  is wrong: it binds R3's pair and some of m1. A gap in the tests, so in R3.
- AS-SORTED-ONE-LAYER: passes, and answers like the tip on 550,000 statements; no difference found.
- BODY-HASHED (a list in an SQL body records its hash functions) and ALL-OF-ANY-OPERATOR-HASHED
  (`< ALL` over nine elements too): both only enlarge the record. C-2u-F5.

## Follow-ups

**C-2u-F4** (tier P; predates the card; not before C-5). A wrong refusal only:
`('1 s'::interval(3))::interval` beside `'1 s'::interval` is 42P10 here and binds on 17.11, which sets the constant's typmod back in
place and adds no node. The base refuses it too.

**C-2u-F5** (tier P; tests only; not before C-5). No row fails when an SQL body's list records
`int4eq` and `hashint4`, or when `x < ALL (ARRAY[… nine elements])` does. Two `t_priv_record` rows,
17.11 asked first. It may go into the rework.
