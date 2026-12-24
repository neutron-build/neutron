Card: C-2u
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: C-2u third gate, after rework 2 (Claude Code session baabd681-6bfe-4c3d-882c-c0366cf293f7, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code)
Date: 2026-12-24
Gate-exit: GATE EXIT=0
Commit: cdd6a850a8e8fab5625b0ad3e60310c57e381f8e
Mutants: R2-LENGTH-UNCOMPARED -> UNCAUGHT, G-TYPMOD-ZERO -> UNCAUGHT, G-NO-LENGTH-ASSIGNED -> t_bind_types, G-LENGTH-TWICE -> t_bind_types, G-CAST-FUNCTION-UNCOMPARED -> UNCAUGHT, G-OF-ELEMENTS-NO-FUNCTION -> t_equal_spellings, M-PARAM-FOLDS -> t_priv_record, M-NULL-TYPMOD-ANY-DROP -> t_equal_spellings, G-FOLD-ARRAY-NULL-LENGTH -> t_priv_record, G-IO-LENGTH-UNRECORDED -> t_priv_record, R2-LENGTH-UNRECORDED -> t_priv_record, R2-TWO-NODES -> t_bind_types+t_equal_spellings, R2-ANY-ARRAY-TARGET -> t_bind_types+t_equal_spellings, R2-LENGTH-DROPPED -> t_bind_types+t_priv_record, R2-LENGTH-WITHOUT-TYPMOD -> t_priv_record, R2-FLAG-ALWAYS -> t_bind_types, R2-ROW-OF-THE-ARRAY -> t_bind_types+t_equal_spellings+t_priv_record, G-LENGTH-AFTER-CAST -> t_priv_record, R2-LENGTH-BODY-UNSEEN -> UNCAUGHT
Followups: C-2u-F4, C-2u-F6, C-2u-F7, C-2u-F8, C-2u-F9

R4 and R5 of the second gate (51ed2172) are repaired, R4 as a class. An array value cast to another
element type with a typmod is one node, and every walk that reads an element cast reads its length
coercion too: the comparison, the privilege record, its body walk, the grouping check. What 51ed2172
and f73ac746 found right and this diff (4 source and 3 test files) cannot move stands.
Evidence: `~/.cache/nv3-review/gate-C-2u-4/`.

## The points

**Fresh gate.** `fresh-gate:` commit cdd6a850, base caba5b8453a82cc3eb075ae6c18517274d4bf26b, every
step EXIT=0, last line `GATE EXIT=0`.

**1. R4, the class: closed.** My own generators write one expression that holds an array value's cast
twice, in two spellings, into 34 and then 37 contexts: select list with ORDER BY and GROUP BY,
output names, HAVING, UNION, UNION ALL and INTERSECT arms, VALUES, COALESCE, CASE, GREATEST, ANY and
ALL, JOIN … ON, subquery and FROM-subquery outputs, INSERT, UPDATE SET, ON CONFLICT, RETURNING,
DELETE, and `$1`, `$2`. 17.11 was asked each.

| Set | Asked | Binds here only: base -> 4d46bcf8 -> tip | Both bind, tip |
|---|---|---|---|
| n1 (seed 4411) | 90,000 | 7,242 -> 3,987 -> 0 | 46,625 |
| n2 (seed 90211) | 40,000 | 3,345 -> 1,826 -> 0 | 22,872 |
| the second gate's 15 sets again (z2, r4 to r9, i1 to i3, w1, lv, h1, g1, g2) | 931,160 | tip 33, all of z2 | 395,441 |

The 33 are 42P01 on 17.11 for a table its set-up lacked; point 2. Refused here and bound there: 4,094
of n1 and 432 of n2, the same as at 4d46bcf8, all of older rows (DISTINCT ON, a FROM subquery's
column aliases, a scalar `(VALUES …)`), none for equality.
Trees of both sets, with the element expression of every array coercion written out: of the 69,497
that bind on both sides 60,437 are equal, and the other 9,060 are INSERT's own coercion, which 17.11
holds beside the source (allowed, C-2i D-1), or C-2u-F4's interval constant.
The exceptions the brief allows, E-1 and the double's inputs (C-2u-F6), did not occur in n1 and n2.

**2. The claims.**
- "470 and 278 are all 22007": shown. They are `'1'` and `'2'` read as a time or a timestamp. With
  those constants replaced by NULL all 748 were asked again: none binds here only.
- "z2's 33 are all 42P01": shown, table `ta`. All 147 statements of z2 that name `ta` were asked again
  with the table there: none binds here only.
- R2-LENGTH-UNCOMPARED passes the suite: equivalent. With type and typmod equal the length
  function is the same, so only `explicit` can differ, and it is false only on a DML's own coercion,
  made after the query's comparisons. Built and asked 326,775 pairs (n1, n2, r6, r9, i2, z2): every answer is
  the tip's, byte for byte.
- R2-LENGTH-BODY-UNSEEN is equivalent: the function of a length coercion is the target type's
  same-type `pg_cast` row; all ten on 17.11 are of language internal, so no body is ever walked.

**3. The record: never smaller than the base's where 17.11 needs the function.** 24,000 of my own
(seed 9917), each needed function revoked on 17.11: 15,549 of them answered with a set, and those
were compared.

| Place | Compared | Smaller: base | 4d46bcf8 | Tip |
|---|---|---|---|---|
| queries, DML, RETURNING | 9,982 | 6 | 0 | 0 |
| CHECK constraints | 1,451 | 0 | 0 | 0 |
| defaults and generated columns | 1,026 | 0 | 0 | 0 |
| SQL bodies | 2,358 | 10 | 8 | 8 |
| prepared, `$1` | 732 | 0 | 0 | 0 |

The 8 are bodies that hold a subquery directly; the test double keeps none of it, and the base lacks
the same functions. The tip's record is 4d46bcf8's on every one compared. The record holds the length
coercion's function before the conversion's, once.

**4. Rows, mutants, scope, Acceptance.** R5's three rows are there, each as 17.11 answers. Mutants
below. Lines 1 to 11 of the Acceptance pass on a clean clone (45 tests in 11 result lines; 21 and 2 by
name; the capped release build in 147 s on a loaded host); line 12 is the fresh gate. The rework touches
7 files, all in Touch only.

## Mutants
45 tests passed before and after, on one extract of the tip. Work 3c's two, M-PARAM-FOLDS and
M-NULL-TYPMOD-ANY-DROP, are killed. Of the implementer's nine on the new code seven are killed, and the
two others are equivalent (point 2). Of my eight, six are killed, and
- G-TYPMOD-ZERO (`typmod >= 0` as `> 0`) passes and would lose the coercion of a typmod of 0: C-2u-F9.
- G-CAST-FUNCTION-UNCOMPARED passes; equivalent by reading, not measured: source type, target type and
  context fix the cast function, and the comparison has compared both types.
The earlier gates' mutants outside the changed lines I did not run again.

## Follow-ups

**C-2u-F4** (tier P; predates the card; not before C-5; a wrong refusal only).
`'1 s'::interval(3)::interval` beside `'1 s'::interval`. To be judged only after C-2u-F6.

**C-2u-F6** (tier P; tests only; predates the card; not before C-5). The double's date input refuses
`'2020-01-01 1:2:3'`, which 17.11 takes, and its interval input keeps the digits a typmod cuts.

**C-2u-F7** (tier P; predates the card; not before C-5). `Place.level` in priv.rs names an outer
query's level in a clause that opens none, and nothing reads it: drop it or make it right.

**C-2u-F8** (tier P; predates the card; its row exists). `(SELECT * FROM (SELECT i) s)::numeric(5,2)`
is named `?column?` here and `i` on 17.11. Not before C-5; card C-2x takes it if its files allow, as its row says.

**C-2u-F9** (tier P; tests only; from this rework; not before C-5). No row casts an array value to a
typmod of 0. With `typmod > 0` for `typmod >= 0` in `coerce`, `NULL::date[]::timestamp(0)[]` keeps its
type and loses its length coercion, from the tree and from the record, and the suite passes. The code
is right. One row of it in t_bind_types (`First::Elements`) and one in t_priv_record hold it.
