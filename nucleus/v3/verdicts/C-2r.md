Card: C-2r
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: nv3-C-2r-regate-1 (Claude Code session 95252f3e-4da0-41a7-998b-92d95a0c1275, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code), over the first gate nv3-C-2r-gate-1 (session 77562554-27b2-4d3f-a5ca-9114ae0f962d, verdict 0c0db232 on 0103d9df)
Date: 2026-12-22
Gate-exit: GATE EXIT=0
Commit: 989fc7d85481161b6474ced5a05953be9c3fcf07
Mutants: 1 JOIN-PIN -> t_stack_shapes (overflow), 2 JOIN-UNGROUPED -> t_join_grouping and t_stack_shapes and t_surface_dropped, 3 CROSS-WAITS -> t_join_grouping, 4 CROSS-NO-INPUT -> t_join_grouping, 5 OUTER-RESETS -> t_join_grouping, 6 LABEL-WAITS -> t_join_grouping, 6b FROM-CLEARS-NOTHING -> t_join_grouping and t_stack_shapes and t_surface_dropped, 7 DISTINCT-FROM -> t_join_grouping, 8 NAME-IS-WORD -> t_join_grouping, 9 ONE-GROUP -> t_join_grouping, 10 BRACKETS-UNBOUNDED -> t_stack_shapes, 11 BRACKETS-63 -> t_stack_shapes, 12 BRACKETS-TOTAL -> t_stack_shapes and t_bind_limits, 13 PIVOT-FREE -> t_stack_shapes, 14 PIVOT-ONE -> t_stack_shapes, 15 IN-SUBQUERY-LATE -> t_stack_shapes and t_limit_scope and t_bind_surface, 16 TYPE-ONE-SUFFIX -> t_stack_shapes, 17 CAST-INNERMOST-NAME -> t_stack_shapes, 18 EQ-ARGS -> t_stack_shapes, 19 EQ-LENGTH -> t_stack_shapes, 20 CLONE-ORDER -> t_stack_shapes, 21 EQ-DERIVED -> t_stack_shapes (overflow), 22 CLONE-DERIVED -> t_stack_shapes (overflow), I1 AS-IS-WORD -> t_join_grouping, I2 AS-SELECT-NAME -> t_join_grouping, I3 RETURNING-NO-LIST -> t_join_grouping, I4 SEMI-KEEPS -> t_join_grouping, G1 FROM-KEEPS-LIST -> t_join_grouping and t_stack_shapes and t_surface_dropped, G2 USING-UNREAD -> t_join_grouping, G3 CLOSE-LOSES -> t_join_grouping, G4 OPENS-UNSORTED -> t_join_grouping and t_stack_shapes, G5 NATURAL-WAITS -> t_join_grouping, G6 LEFT-RESETS -> t_join_grouping, G7 EQ-HEAD -> t_stack_shapes, G8 CLONE-SUBQUERIES -> t_stack_shapes, G9 ARRAY-TYPMOD -> t_bind_types and t_distinct_from_array, G10 STACK-2MIB -> t_stack_shapes (overflow), G11 DISTINCT-FROM-ANY -> UNCAUGHT (F4), G12 NOT-DISTINCT -> UNCAUGHT (F4), G13 UNPIVOT-FREE -> UNCAUGHT (F4), G14 EQ-SUBQUERIES -> UNCAUGHT (F4), G15 EQ-TYPMOD -> UNCAUGHT (F4), G16 IN-SUBQUERY-NOT-LOST -> UNCAUGHT (F4), G17 NAME-BOUND-LOST -> UNCAUGHT (F4), G18 COLLATED-ELEMENT -> UNCAUGHT (F4), G19 JOIN-IN-LIST -> UNCAUGHT (equivalent), G20 ON-IN-LIST -> UNCAUGHT (equivalent)
Followups: C-2r-F3, C-2r-F4

## Re-gate, and who measured what

merge-card.sh refused the first verdict's merge: the card changed docs/ (D-9) and is
not of Class spec. The sentence is now card C-2-SPEC-5. This verdict covers the tip
without it.

**The second gate (nv3-C-2r-regate-1) measured, on 989fc7d8:**
- `git diff` of 0103d9df and the tip, both ways, names two files:
  `verdicts/C-2r.md`, added, and `docs/C-2-binder.md`, whose blob is the base's again
  (d045e5ca). The trees of the crate's `src/` (cf715206) and `tests/` (3d416293) are
  the same objects at both commits. So the first gate judged this code.
- The fresh gate, once, with the scaffold's script of 922bb98d: `fresh-gate: commit
  989fc7d8…`, `fresh-gate: base 922bb98d…`, every STEP EXIT=0 (enforcement-tests
  skipped: no scripts/ or tools/ change), last line `GATE EXIT=0`. Its stderr holds
  one line, `sh: 0: getcwd() failed`.
- Acceptance lines 1 to 12 pass, run in the worktree with an empty target directory.
  A first run, in the target directory both fresh gates had used, failed line 5: its
  release library was C-2-SPEC-5's, which has the base's code, and cargo took it for
  this worktree's (`unresolved import … MIN_STACK`, reproduced by building the base
  first in a new directory). That is my setup, not the card. Two worktrees must not
  share a target directory. The two gate runs did not mix: each ran its own number of
  tests, 14 and 13 in bind_surface.
- Least stack, with a probe of its own on cargo's builds, to 1 KiB in release and 4
  in debug: 2,341 KiB for the implementer's statement, 2,357 with `CREATE TABLE x AS `
  before it, 8,443 in debug at 44 levels. They agree with the first gate's figures.

**The first gate (nv3-C-2r-gate-1) measured everything below** on 0103d9df: all
mutants, all sweeps, 17.11's answers, the stack search. "I" and "my" below are that
session's. Of it the second gate repeated only the three stack figures above.

**Corrected here,** two slips of the first verdict: it searched 84 nesting forms, not
82 (its list holds 84; with the old 54 they give 52 cycles of one form and 2,726 of
two, the 2,778 below); and the debug worst case stands at 44 levels, not 45 (45 is
past the parser's limit: 54001, 7,816 KiB).

## Summary

No statement of mine overflows the stack the crate now asks for, and none that binds
at the base answers otherwise at the tip, but right-nested joins past the nesting
limit. The rewritten `group_joins` gives every join tree I made the grammar's
grouping. It has one gap, which no catalog of today can reach: a function named
`join`, called without quotes, is read as a join (F3). It ends in a refusal, never in
another tree. Several rows are missing (F4, tests only).

The first gate's fresh gate, on 0103d9df, ended in `GATE EXIT=0` too, and Acceptance
lines 1 to 12 passed there. Scope at the tip: seven files of the crate and this
verdict, all in Touch only.

My release probes of base and tip are byte-identical to the implementer's, though
built in target directories of my own, so his release figures and mine are of the
same binaries.

## The numbered points

**1. group_joins.** Every place where its words stand, base against tip:

| Set | Statements | Bound at the base and changed |
|---|---|---|
| hand list: labels, clauses, statement kinds, FROM items | 11,427 | 0 |
| join trees as written, two seeds | 120,000 | 0 |
| the same and the hand list with one to three tokens changed | 90,000 | 0 |
| gen.py, a seed of mine, flat | 60,000 | 0 |

- **The tree.** Each of the 120,000 trees was also written with all its parentheses
  (LEFT, RIGHT, FULL, CROSS, NATURAL, USING; subqueries in ON and FROM; UPDATE,
  DELETE, INSERT with ON CONFLICT and RETURNING; labels; comments). The bound
  statement at the tip equals the one the **base** binds from the full form in every
  one that binds, 48,564, and 13,053 of these were 42601 at the base. The refused
  ones have the same answer, but for the column a syntax error names.
- **17.11.** 4,000 SELECTs as views, as written and in full parentheses: 2,292 are
  created, and `pg_get_viewdef` of the two is the same text in all 2,292; the other
  1,708 are 42702. So the grouping I compared with is 17.11's. Where the tip answers
  without 0A000, its answer has 17.11's class in all 1,449.
- **Changed answers.** I asked 17.11 for 8,264 of them (all of the hand list that
  can be prepared, a sample of 6,000 of the others). 1,679 now bind: 1,654 run
  there, and 25 are 42601 there for an alias or a label only the pin accepts
  (`t AS inner`), which the base takes too. What 17.11 runs and the tip refuses with
  42601 is 19 statements, each a word the pin takes for its own (`asof`,
  `match_condition`), 42601 at the base too.
- **By reading.** The only places left where JOIN is no join, outside a list, are a
  function's and a type's name: F3. A wrong pair of parentheses always holds a JOIN
  word inside an expression, so it cannot parse.

**2. The stack.** Least stack, bisected to 1 KiB in release and 4 to 16 KiB in debug:

| Build | Worst found | Of MIN_STACK | Statement |
|---|---|---|---|
| release | 2,358 KiB | 76.8 % | `CREATE TABLE x AS ` before the implementer's (his own: 2,342, confirmed) |
| debug | 8,443 KiB | 51.5 % | `CREATE TABLE x AS SELECT 1 FROM ` and 44 levels of `(t CROSS JOIN `, chain of 9,999, cut off |

- Searched: 84 nesting forms the implementer's list lacks (INSERT, UPDATE, DELETE and
  MERGE in WITH; procedural statements; JSON_TABLE, XMLTABLE, window frames; joins
  whose parentheses group_joins writes), alone, in all 2,778 cycles of one or two and in
  4,000 sampled cycles of three; 900 cycles of two in debug; 61 statement heads
  before the four costliest nests. No overflow.
- Every chain costs the same 64 bytes an operator, at most 653 KiB.
- **Recursion on length.** 1,054 repeated parts in every statement kind, 4,999, 9,990
  and 20,000 times, both builds: none needs even a third of MIN_STACK. 494
  subqueries repeated as GROUP BY, ORDER BY, HAVING and other keys, by 19 kinds of
  chain: no overflow. scc.py over src/ and the pin, read again: nothing the card's
  table misses that this dialect reaches (MATCH_RECOGNIZE patterns also recurse,
  and are off).

**3. D-6.** `eq` destructures `Expr`, so all five fields are compared, and `clone`
builds the literal, so all five are copied. Against the derived `Debug`, which prints
every field: 62,773,929 pairs of expressions from 4,179 bound statements, equal when
and only when their text is (12,885 pairs); 74,261 copies and 4,179 whole statements
print as their originals. `Parsed` loses `Clone`; nothing in the workspace used it.

**4. Must be zero: it is.** The sets above; the 2,467,921 saved statements, run again
by me; 150,000 statements over casts, array suffixes, IN and BETWEEN, where not one
answer changes; 30,000 chains in nests. No panic, no overflow.
- The implementer's 84: I wrote the grammar's parentheses into each with a pass of my
  own, and the **base** answers all 84 with the nesting refusal. My seed gave 86 more,
  with the same result.
- **The smallest has one right-nested join, not seven.** Seven is the least in his
  sample. `SELECT ` + `(` 44 times + `(SELECT 1 FROM t JOIN u JOIN u v ON true ON
  true)` + `)` 44 times binds at the base and is 54001 here, and so are 23 FROM
  subqueries around that join. Written with its parentheses the base refuses both. It
  is the card's rule: such a join is one level, wherever it stands.

**5. D-9.** Withdrawn from this card; the sentence is judged in verdict C-2-SPEC-5. It
is true as measured: 2,342 KiB, 46 brackets, 9,900 operators (` COLLATE x`). lib.rs
says 3 and 16 MiB and cites §1.3, so C-2-SPEC-5 must merge first, as its card orders.

**6. The stack left for C-2l-F5.** Binding starts when the parser's frames are gone,
so the two peaks do not add. Binding alone, 46 levels, release / debug:
`SELECT 1 UNION (` 359 / 1,063 KiB; today's XX000 shape stops at 79 / 335. A repair
that binds the INTERSECT operand by one more call of the set functions a level costs
at most about twice the first: some 720 / 2,130 KiB (an estimate). That leaves about
2.3 of the 3 MiB, and the parse peak stays the greater. A repair in the parse step
that writes parentheses would count toward the nesting limit and make the nest
shallower. MIN_STACK is to be measured again in either case.

## Sentences ruled here, no reason to reject
- D-2 and the comment on `MAX_OPEN_BRACKETS`: "what the parser accepts within its
  nesting limit opens at most 48". Wider than the truth: `GROUP BY GROUPING SETS
  ((…))` around subqueries opens 71 and was 0A000 at the base; it is 54001 now.
  GROUPING SETS is outside the slice, and I found no form in the slice above 48. The
  bound is right today. The card that adds GROUPING SETS must look at it again; F3
  corrects the comment.
- RESULT, "at least 7 right-nested joins": see point 4.

## Follow-ups

**C-2r-F3** (P, card's own; not before C-5, but before a catalog can hold a function
of a user). `group_joins` reads JOIN as a join wherever it stands outside a list. As
a function's name it is an expression: 17.11 runs `SELECT count(*) FROM t JOIN u JOIN
u v ON join(1) = 1 ON true` when `public."join"(int)` exists (observed); here the
statement is 42601, where the base answers 42883 for want of the function and would
bind with it. pg_catalog has no function or type of that name (observed), so nothing
that binds today is lost. The repair: a JOIN that stands where an operand or a type
is expected (after an operator, `::`, `(` of a call, a comma or ON, AND, OR, NOT,
WHERE …) is a name. With it, the comment on `MAX_OPEN_BRACKETS` names GROUPING SETS.

**C-2r-F4** (S, tests only; not before C-5). Rows for the surviving mutants; the code
is right in each.
- New code: `SELECT 1 distinct FROM t JOIN u JOIN u v ON true ON true` and `SELECT
  DISTINCT FROM …` with the same joins (G11); `SELECT 1 IS NOT DISTINCT FROM 2 join, 2
  join, 3 using, 4 using` (G12); 4,999 and 5,000 UNPIVOT (G13); two subqueries under
  GROUP BY that differ only inside a subquery of theirs (G14), or only in a typmod
  (G15).
- Older gaps in code the card moved: no test sees `NOT IN (SELECT …)` bound without
  its NOT (G16); a cast over `(SELECT * FROM …)` named by the wildcard's column (G17);
  the collation of an array's element type, if the pin can parse one (G18).

## Not run
- The wasm32 stack, and threads on Windows and macOS (the card lists them as
  unmeasured).
- 3-form cycles are a sample, and debug was searched less than release. The figures
  are the worst found, not a proof.
- 17.11 was asked about a sample of the statements with changed tokens, not all.
