Card: C-2u
Class: core
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: C-2u second gate, after rework 1 (Claude Code session 6019deaf-9582-4913-89bc-bbb1b1393427, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code)
Date: 2026-12-23
Gate-exit: GATE EXIT=0
Commit: 4d46bcf89a579f06de5154d7968c23c9b9440aed
Mutants: HELD-NOT-DESCENDED -> t_equal_spellings, CASE-OPERAND-READ -> t_equal_spellings, HOLDER-FROM-ABOVE -> t_equal_spellings+t_operand_once, FORM-COMPARED -> t_equal_spellings, METHOD-COMPARED -> t_equal_spellings, CALL-IS-NO-CAST -> t_equal_spellings, LENGTH-CALL-UNSEEN -> t_equal_spellings, LENGTH-FLAG-IGNORED -> t_equal_spellings, LENGTH-TYPMOD-IGNORED -> t_equal_spellings, FLATTEN-ANY -> t_equal_spellings+t_operand_once+t_operand_reads, FLATTEN-NEVER -> t_equal_spellings+t_operand_once+t_operand_reads, PARENTHESES-STOP -> t_equal_spellings+t_operand_reads, NOT-IN-ANY -> t_equal_spellings+t_operand_reads, NOT-IN-OR -> t_equal_spellings+t_operand_reads, ONE-CONSTANT-IS-A-LIST -> t_equal_spellings+t_operand_reads, NOT-IN-SUBQUERY-LOST -> t_equal_spellings+t_operand_reads, DISTINCT-NOT-LOST -> t_equal_spellings+t_operand_reads, CASE-LEAF-COPIED -> t_operand_once+t_operand_reads, ELSE-LOST -> t_equal_spellings+t_operand_once+t_operand_reads, ARRAY-CAST-AFTER -> t_equal_spellings, TYPMOD-DROPPED-SILENTLY -> t_equal_spellings, TYPMOD-NODE-IMPLICIT -> t_equal_spellings, FETCH-ROW-IS-INT8 -> t_equal_spellings, HASHED-NOT-IN-UNSEEN -> t_priv_record, NO-EMPTY-LEVEL -> t_equal_spellings+t_operand_reads, OUTPUTS-FOR-ALL -> t_limit_scope, LIMIT-LISTS-HAVE-NO-COLUMN -> t_equal_spellings, NULL-TAKES-ANY-TYPMOD -> t_equal_spellings, INTERVAL-NULL-SHORTCUT -> t_equal_spellings, INTERVAL-NULL-BARE -> t_equal_spellings, FOLDED-NULL-RECORDED -> t_priv_record, FOLD-OVER-ANYTHING -> t_priv_check+t_priv_record, FOLD-OF-ARRAYS -> t_priv_check+t_priv_record, FOLD-OF-SOURCES -> t_priv_check+t_priv_record, FOLD-LENGTHS-ALONE -> t_priv_record, FOLD-ANY-CAST -> t_priv_record, RUN-NOT-CARRIED -> UNCAUGHT, INTERVAL-DROP-IS-A-NODE -> t_equal_spellings, SOURCE-RUN-UNSEEN -> t_priv_record, M-PARAM-FOLDS -> UNCAUGHT, M-ANY-CONSTANT-FOLDS -> t_priv_check+t_priv_record, M-CASE-FOLDS -> t_priv_check+t_priv_record, M-COALESCE-FOLDS -> t_priv_check, M-SUBQUERY-FOLDS -> t_priv_check+t_priv_record, M-COLUMN-FOLDS -> t_priv_check+t_priv_record, M-LEVEL-NEVER-CLOSED -> t_equal_spellings, M-EQ-IGNORES-OF-SOURCE -> UNCAUGHT, M-CLONE-LOSES-OF-SOURCE -> UNCAUGHT, M-FOLDED-LEAKS-DOWN -> UNCAUGHT, M-NULL-TYPMOD-ANY-DROP -> UNCAUGHT, M-INTERVAL-DROP-ANY-CONST -> UNCAUGHT, HELD-FIRST-ANY-PLACE -> t_equal_spellings, LAYERS-UNCOMPARED -> t_equal_spellings, BODY-HASHED -> t_priv_record, ALL-OF-ANY-OPERATOR-HASHED -> t_priv_record
Followups: C-2u-F4, C-2u-F6, C-2u-F7

R1, R2 and R3 of the first gate (f73ac746) are repaired, each as a class. One defect remains, which
that gate did not meet: an array value cast to an array of another type with a typmod binds beside
the same cast written in two steps, and 17.11 refuses the pair. The base has it too, as it had R1 and
R2; the card sets such pairs to zero. The cause is one place, and a trial repair is measured below.
Two mutants of the new code pass the suite and are wrong, one of them on the privilege record.
Evidence: `~/.cache/nv3-review/gate-C-2u-3/`.

## The rework

**R4. An array value cast to another element type with a typmod.** 17.11 makes ONE array coercion,
whose element expression holds the element's cast and its length coercion. Here it is two nodes, the
cast to `T[]` and a length coercion over it, which is the tree of `x::T[]::T(n)[]`:

    SELECT DISTINCT NULL::int4[]::varchar(3)[] FROM tv ORDER BY NULL::int4[]::varchar[]::varchar(3)[]
    SELECT ARRAY[v]::text[]::varchar(3)[] FROM tv GROUP BY ARRAY[v]::text[]::varchar[], i

17.11: 42P10 and 42803. The base and the tip bind both; the second finds the key inside the item.
Any value but an `ARRAY[…]` directly under the cast has it (D-7 casts that one's elements): a NULL, a
literal, coalesce, CASE, a subquery, a cast over a cast.

| Set | Asked | Binds here only, base -> tip | With the trial |
|---|---|---|---|
| z2, aimed at it | 1,764 | 532 -> 256 | 0 |
| r9, chains of array casts in 8 contexts | 60,000 | 8,072 -> 4,501 | 0 |
| r6, R2's random pairs | 90,000 | 13,925 -> 8 | 0 |

Cause: `coerce` (bind/coerce.rs) builds the array cast with typmod -1 and `same_type` puts the
length coercion over it. Trial: where the value cast is itself of an array type and `same_type` added
the length coercion, the cast below it takes the target's typmod, which no written cast can give it.
No new refusal in these sets or in i2, r7, h1 and w1. The suite passes (45),
and 76,933 privilege records are unchanged.
The test must be on the type cast FROM. With the target's alone, `v::varchar(3)[]` (an I/O conversion,
two nodes on 17.11 as well) is refused beside `v::varchar[]::varchar(3)[]`: 100 of w1's 900, and
t_bind_types fails. Another form of the repair is as good if the counts are.

**R5. Rows.** 17.11 asked first; no new test function.
- R4's two statements, one of a literal or a subquery's array, and as a pair that binds
  `v::varchar(3)[]` beside `v::varchar[]::varchar(3)[]`.
- `$1::varchar(3)` with `varchar` revoked, a prepared statement: 17.11 denies it under a generic plan
  and the tip records it, but no row does. With M-PARAM-FOLDS (a parameter folds as a NULL constant)
  the suite passes. By the code the length coercion is
  then left out for every such parameter, the harm point 3 warns of; how many records of my sets
  would lose it is UNMEASURED.
- `NULL::varchar(3)::varchar` beside `NULL::varchar`, 42P10 on 17.11 and here. With
  M-NULL-TYPMOD-ANY-DROP (interval's rule of a dropped typmod, for every type) the suite passes, and
  2,517 of i2's 45,011 pairs and 1,993 of r6's bind wrongly.

## The points

**Fresh gate.** Scaffold f2426f789a65b7798a7f60ec70bdea971237111d, `fresh-gate:` commit 4d46bcf8, base
f2426f78, every step EXIT=0, last line `GATE EXIT=0`. The rework touched 8 files, all in Touch only.
What the first gate judged and this diff cannot move stands: its points 2, 3 and 5, and the 40,000
nestings of point 6.

**1. R1: closed as a class.** The empty level is opened for every set operation with a count and is
closed before the error of a count is returned. The implementer's table of places is complete as far
as I could find by reading each reader of a level. `Place.level` of priv.rs answers wrongly in such a
clause and nothing reads it, as the table says.

| Set | Asked | Binds here only, base -> tip | 42P10 or 42803 here only, at the tip |
|---|---|---|---|
| lv, the first gate's | 3,600 | 20 -> 0 | 0 |
| i1, i3, the implementer's | 39,774 | 292 -> 0 | 0 |
| r4, r5, mine: lists, aggregates, subqueries, 1 to 3 levels out | 190,000 | 883 -> 0 | 0 |
| r8, mine: names, barriers, merged columns, stars, DML | 150,000 | 0 -> 0 | 0 |

Trees, 229,774 statements of r4, r5, i1 and i3: 2,113 differ from 17.11's: 2,110 nested set
operations that my dump of 17.11 lists flat, and 3 a VALUES item's conversion (the first gate's
allowed form).

**2. R2: closed but for R4.** 135,011 pairs of r6 and i2: binds here only 24,311 -> 8, all R4. Refused
here only for equality: 29, a length coercion written as a call (C-2u-F2) or a string's interval
(C-2u-F4). Trees of 195,011 statements (r6, r7, i2): different are INSERT's coercions, held in the
source here and beside it there (allowed, C-2i D-1), C-2u-F4's form and R4's. I/O casts of a scalar to
an array, w1: 900 of 900 as 17.11.

**3. The record: never smaller than 17.11's through this card.** Each function revoked alone; varchar,
numeric, interval, timestamp, timestamptz and time, scalar and array:

| Place | Compared | Smaller, base | Smaller, tip |
|---|---|---|---|
| queries, DML, RETURNING, ON CONFLICT | 234,021 | 2,857 | 29 |
| CHECK constraints | 33,184 | 82 | 0 |
| defaults | 30,771 | 128 | 0 |
| generated columns | 18,854 | 41 | 0 |
| SQL bodies | 31,752 | 39 | 0 |
| prepared, `$1` NULL, generic plan | 5,073 | 5 | 0 |

The 29 are `INSERT … SELECT DISTINCT` with a converting column, the same at the base: C-2l-F2, open.
Of the 353,655 the tip records less than the base in 8,767, none of it a function 17.11 checks. A
parameter's, a column's, a subquery's, CASE's and COALESCE's NULL are recorded.
**A fault of the earlier probes, for whoever uses them again:** `need()` in the first gate's `p0`,
`p1` and the implementer's `pn`, `pr` returns on an error without taking back what it had granted, so
later statements of the session need too little on 17.11 (`UPDATE tv SET v = v::varchar` came out as
needing nothing; it is denied `varchar`). My counts, `p0` and `p1` among them, are asked again with
that repaired; `pn` I did not ask again.
Larger than 17.11 where the base is not: 656 rows, §8 O-8's strictness, such as
`INSERT INTO tv(v) SELECT NULL::varchar(3)::varchar`. No finding.

**4. Rows and mutants.** R3's rows and C-2u-F5's two kill theirs; C-2u-F5 closes with this card.
RUN-NOT-CARRIED changes cost alone: a child of a run has the answer of its parent.

**5. Zero: no, for R4 only.** No panic in any set. Over the first gate's and the card's sets
(pg, pd, ph, pq, te, k1 to k4, g1, g2, m1, lv, h1; 1,320,061) binds here only 0, and the answers are
those of 7cf9b4ad but in lv (40) and h1 (7), the repairs. e3 (E-1): 21,876, unchanged, as ruled.
Statements 17.11 and the base answer alike and the tip otherwise: 0 but for 17 of r6 and r7, all
`ARRAY['2020-01-01 1:2:3.456', …]::date[]`: the element is now read as a date (D-7), and the test
double's date input refuses a time of day where 17.11's takes it. The double's, not the binder's. Of
the 2,467,921 saved statements 504 differ from the base, the card's, no panic.

**6. Cost and stack: hold.** Base, 7cf9b4ad and tip by turns, least of three, on a shared host. An IN
list of 50,000 outer columns in a set operation's LIMIT, twice: 2.44, 2.70, 0.15 s, as it is one array
now. 200 x 200 such set operations as keys 0.29, 0.35, 0.13 s; 4,000 NULLs under three casts 0.005,
0.005, 0.009 s; 400 x 400 lists of 50 columns 3.3, 6.2, 5.9 s, the first gate's worst. Stack: tip and
7cf9b4ad equal in 8 shapes, release and debug. The known worst: 2,357 KiB release, 8,440 debug.

## D-8's wording, the first gate's ruling, carried over
The code is right; C-5 must read the card's sentence so:
- "a node evaluates each argument once" is too wide: CASE and COALESCE stop as AND and OR do.
- With a NULL constant the tree's count is an upper bound: 17.11's planner folds a strict call over
  one, so an error in the call's other argument (`1/0`) is not raised there either.
- The other way for a constant that fails: 17.11 raises 22012 while planning for `a = 9 OR a = 1/0`,
  `a IN (9, 1/0)`, `coalesce(a, 1/0)` and `CASE WHEN a = 1 THEN 1/0 END`, though no row reaches it.

## Mutants
45 tests passed before and after. The card's 23 and METHOD-COMPARED: killed. Of the rework's 15, 14
are killed and RUN-NOT-CARRIED passes (cost alone). The first gate's HELD-FIRST-ANY-PLACE,
LAYERS-UNCOMPARED, BODY-HASHED and ALL-OF-ANY-OPERATOR-HASHED: killed. Its others I did not run again.
Mine, twelve on the new code: six are killed, and
- M-PARAM-FOLDS, M-NULL-TYPMOD-ANY-DROP: pass and are wrong; R5.
- M-EQ-IGNORES-OF-SOURCE and M-CLONE-LOSES-OF-SOURCE: pass; built together they answer as the tip on
  196,886 statements and 90,349 records. No difference found.
- M-FOLDED-LEAKS-DOWN (a run's answer carried below another node): passes. It only enlarges the
  record (6 of 3,553), never makes it smaller. No finding.
- M-INTERVAL-DROP-ANY-CONST: passes; see C-2u-F4.

## Follow-ups

**C-2u-F4** (tier P; predates the card; not before C-5), as the first gate has it. Its obvious repair
(interval's rule of the dropped typmod for every constant) closes the 12 refusals of r6 but cannot be
judged with the test double, whose interval input does not round: `'1.23456 s'::interval(3)::interval`
then binds beside `'1.23456 s'::interval`, 42P10 on 17.11. The double's input comes first.

**C-2u-F6** (tier P; tests only; predates the card; not before C-5). The double's date input refuses
`'2020-01-01 1:2:3'`, which 17.11 takes, and its interval input keeps the digits a typmod cuts.

**C-2u-F7** (tier P; predates the card; not before C-5; no wrong answer today). `Place.level` in
priv.rs names an outer query's level in a clause that opens none, and nothing reads it: drop the field
or make it right before something does.
