Card: C-2y
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: C-2y gate (Claude Code session 3d51c27f-a323-4605-b19a-2d0e9de4ff1b, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card, its prototype nor the code)
Date: 2026-12-25
Gate-exit: GATE EXIT=0
Commit: 4b46c3fe7f5c7a058c087ae8c09d3fb974a617d3
Mutants: RIGHT-OPERAND-FLAT -> t_set_shapes, PARENTHESIZED-VALUES-GENERAL -> t_insert_source, INNER-CLAUSE-IGNORED -> t_insert_source, OUTER-CLAUSE-IGNORED -> t_insert_source, LEVEL-KEPT -> t_insert_source, SOURCE-ALWAYS-UNDER-A-SELECT -> t_insert_source, SOURCE-TYPMOD-IGNORED -> t_insert_source, SOURCE-TYPE-IGNORED -> t_insert_source, NULL-ITEM-NODE-LOST -> t_priv_check+t_priv_record, INNER-LIST-UNCOERCED -> t_unknown_output, ANY-NOT-AN-ARRAY -> t_array_operands, ANY-UNKNOWN-REFUSED -> t_array_operands, ANY-PARENTHESES -> t_array_operands, ALL-PARENTHESES -> t_array_operands, NESTED-CAST-LOST -> t_array_operands, NESTED-AS-ELEMENT -> t_array_operands, NESTED-FIRST-ONLY -> t_array_operands, NESTED-PARENTHESES -> t_array_operands, CAST-TYPE-LATE -> t_array_operands, CASE-WORD -> t_common_convert, NUMERIC-SCALE -> t_common_convert, G-SELECT-FROM-LEVEL -> UNCAUGHT, G-SELECT-FROM-FIRST-COLUMN -> UNCAUGHT, G-SAME-ANY-COLUMN -> t_insert_source, G-SAME-BARE-TYPMOD -> UNCAUGHT, G-OUTPUT-NOT-TYPED -> UNCAUGHT, G-SOURCE-VISIBLE -> UNCAUGHT, G-OUTER-LIST-STALE -> UNCAUGHT, G-WITH-ORDER-BY-PLAIN -> t_insert_source, G-WITH-LIMIT-PLAIN -> t_insert_source, G-NESTED-IMPLICIT -> UNCAUGHT, G-CAST-IMPLICIT -> t_array_operands, G-ROWS-FIRST-TWO -> UNCAUGHT, G-ROWS-ONE-WAY -> t_array_operands, G-ROW-CAST-LOST -> t_array_operands, G-CONVERT-AS-MATCH -> t_array_operands+t_common_convert, G-ANY-UNKNOWN-AS-TEXT -> t_array_operands, G-RIGHT-LEVEL -> t_set_shapes
Followups: C-2y-F2, C-2y-F3

No defect of the card's code was found. In 52,000 random statements of my own none binds to another
column, type or parameter type than on PostgreSQL 17.11; three did at the base. Six wrong versions of
the new code pass the whole suite, so the tests owe rows (F2). One fault older than the card is
recorded because no document names it (F3).
Evidence: `~/.cache/nv3-review/gate-C-2y/` (NOTES.md, `set/`, `out/`, `log/`).

## Follow-ups

**C-2y-F2: rows for six uncaught mutants. Before C-5.** The code is right in all six.
- G-SELECT-FROM-FIRST-COLUMN: every read of `select_from` takes the source's column 1. An INSERT would
  store column 1 everywhere, and no test looks at the numbers. The most important of the six.
- G-SELECT-FROM-LEVEL: the same reads, one level too high.
- G-OUTPUT-NOT-TYPED: the outputs of `select_from` keep the source's types.
- G-OUTER-LIST-STALE: the outputs of the innermost query are not typed again.
- G-NESTED-IMPLICIT: a nested array is cast implicitly; a row like `ARRAY[ARRAY['1']::text[]]::int4[]`.
- G-ROWS-FIRST-TWO: only the first two elements are looked at; `ARRAY[[1], [2], ARRAY[3]]`.
C-2z edits both test files and widens the use of `select_from`: the rows can go there.
G-SAME-BARE-TYPMOD (one SELECT more, the same rows) and G-SOURCE-VISIBLE (a name in a scope that is
closed before anything can read it) need none.

**C-2y-F3: a value for a generated column binds. Before C-5.** 17.11 refuses any source but DEFAULT
with 428C9; the binder has no such check, at the base either. It is all 268 statements of my set that
bind here and that 17.11 refuses.

## The points asked

1. **Against 17.11,** sets of my own; the probes are my own builds.

   | Set | | Base | Tip |
   |---|---|---|---|
   | g1, 52,000 trees (seed 90125) | other column, type or parameter | 3 | 0 |
   | | same answer | 28,003 | 44,225 |
   | | refused here only | 8,095 | 2,091 |
   | | binds here only, all F3 | 211 | 268 |
   | p1, 2,126 privilege records (1979) | with a function missing | 0 | 0 |
   | p2, C-2w's shapes under an INSERT's set operation | with a function missing | 139 of 561 | 179 of 797 |

   p2's missing functions are C-2w's fault: with its rework 1 (010ee7b5..c7fec71c) applied here,
   0 of 797. Rows were run too, 22,000 (seed 4711) and 22,000 with total orders (60221). In the second
   set 38 statements end in an error here only and 3 give other values. C-2z's prototype repairs 40 of
   these 41: a SELECT under ORDER BY with LIMIT, OFFSET or FETCH, the class that card names. The last is
   which of 1.0 and 1.00 EXCEPT ALL keeps. In the first set all the differences stand under a LIMIT,
   OFFSET or FETCH without an order. No wrong binding or stored value was found that neither card names.
2. **Departure 1 is complete and refuses nothing 17.11 takes:** 43 by 43 pairs of elements, nested, under
   casts, with parameters and empty rows, in 24 places (IN, ANY, INSERT, VALUES among them). No mixed row
   binds. 174 statements meet another fault first (the known F1).
3. **The regressions:** the implementer's sorting holds. They are statements with two faults, of which
   another is now met first; `$2` or a literal before ANY over a subquery, the same; and `(VALUES
   (NULL))` without a length call, as in a plain VALUES, with the same value. The 331 that bind here
   only: 228 aliases without AS (C-2x's open point 2), 101 `interval` and 2 `time` literals; in 329 the
   base binds the same construct in a statement it can read.
4. **The hand placements are right.** The source differs from the prototype in departure 1, in a deleted
   line that has C-2v's signature, and in `distinct_types: Vec::new()`: `select_from`'s SELECT has no
   DISTINCT, and the field is filled for DISTINCT alone. C-2v's order, the first column's fault first,
   is kept.
5. **Mutants:** the card's 21 all ran on this tip and all are caught by the test named. Of my 17, 9 are
   caught.
6. **Cost:** least user CPU by turns, sizes cut, host at load 120 to 140, so only large changes would
   show: none does (UNION chain 0.152 -> 0.161 s, over an INSERT 0.251 -> 0.189, INTERSECT in
   parentheses 0.119 -> 0.128, INSERT VALUES … LIMIT 0.281 -> 0.260). **Stack,** KiB, release then debug:
   nest of 40 of UNION … INTERSECT (…) 583 and 1,567, refused at the base; with parentheses, 20 deep,
   343 -> 375 and 983 -> 1,047; 20 subqueries 279 -> 319 and 1,127 -> 1,191; §1.3's deepest statement
   1,767 -> 1,767 and 3,806 -> 3,806. **Scope:** the ten files of Touch only; no `unsafe` or `unwrap` added in `src/`.
   **Acceptance,** on a fresh clone at the tip: all lines pass (the suite: 12 result lines, 58 of 58 passed;
   the changed binary 31; the four new tests by name), line 12 by the gate run of point 7. Line 8 passed
   the first time, 173 s at load 37, with no release dependencies built before. The implementer's one
   timeout fits load, not code: 325 s at load 115 there, 152 s at load 61 to 80. The base's build was
   not timed.
7. **The gate run:** the scaffold's fresh-gate.sh, `fresh-gate: base
   288067ce73ea3dcba5ab979482bed0fb61f240c7`; last line `GATE EXIT=0`. It is the second run: the first was
   stopped by my own 30-minute limit, without a `GATE EXIT`.

**C-2w's repair meets no hunk of this card in the text:** C-2y touches neither `priv.rs` nor
`statement.rs`, and the patch applies cleanly. In meaning two hunks of `bind/query.rs` meet it:
`select_from` puts a whole source into a FROM, and `bind_set_leaf` nests a right operand as a query. The
repaired walks enter both.

NIT: the 42601 for a mixed row names another token than 17.11 in one form, `ARRAY[[1], a]`: `near ","`,
where 17.11 names `a`.

**Not run:** the implementer's saved sets again as a whole (I sorted his answers); the chain of 9,900
operators alone in debug; `t_stack_shapes` in release; C-2w's rework after c7fec71c.
