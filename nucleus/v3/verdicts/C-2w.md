Card: C-2w
Class: core
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: C-2w first gate (Claude Code session 57fddc7d-985c-411d-8f57-875b373bd0d7, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code)
Date: 2026-12-24
Gate-exit: GATE EXIT=0
Commit: 010ee7b5343e1ded510f0fa6379b3b9a55931565
Mutants: BODY-NEGATOR-LOST -> t_priv_gaps, DISTINCT-COERCED -> t_priv_gaps, TIES-OF-ONE-PARENTHESIS -> t_priv_gaps, OUTER-OWN-LEVEL-ONLY -> t_priv_gaps, OUTER-NOT-IN-DML-ON -> t_priv_gaps, MERGED-SOURCE-UNREAD -> t_priv_gaps, PARENTHESES-TWICE -> t_priv_nested, OWN-ITEM-SUBQUERY-UNSEEN -> t_priv_gaps, OWN-MERGED-BY-NUMBER -> UNCAUGHT, G-DISTINCT-FIRST-TYPE -> t_priv_check+t_priv_gaps, G-TIES-INNERMOST -> t_priv_gaps, G-TIES-NOT-IN-SETOP -> t_priv_gaps, G-JOINS-UNDER-NOT -> t_priv_gaps, G-TIES-OUTERMOST-KEYS -> UNCAUGHT, G-NEGATOR-OF-OP-ALONE -> UNCAUGHT, G-ANY-OF-EQUALITY-ALONE -> UNCAUGHT, G-FROM-FIRST-ITEM -> UNCAUGHT, G-VALUE-SUBQUERY-ROOT-ONLY -> UNCAUGHT
Followups: none

The four classes of the card are closed for every statement its author and implementer asked. They are
not closed as classes: two kinds of statement run here that 17.11 denies. Both have one cause, a walk
that enters a subquery and not the subqueries in its FROM. A trial repair brings both to zero.
Evidence: `~/.cache/nv3-review/gate-C-2w/` (NOTES.md; `mine.py`, `mine2.py`, `set/`, `out/`).

## The rework

**R1. Class 4: what an outer column stands for, when a FROM subquery lies below it.** `outer_columns`
follows a FROM subquery's output to its expression, and reads the subqueries of that expression by
their roots alone. Its first loop calls `push_from_entries` for the ANY's own queries; its second loop,
over `inner`, does not. So an outer column that stands below such a FROM, and that no output read
from outside leads to, is lost: in a WHERE, LIMIT, GROUP BY or ON, in a second arm of a set operation,
in a VALUES list.

    SELECT 1 FROM (SELECT i, (SELECT q.x FROM (SELECT 1 AS x WHERE tv.tx IS NOT NULL) q) AS y FROM tv) s
      WHERE i IN (SELECT DISTINCT CASE WHEN s.y IS NULL THEN 1 ELSE u.a END FROM u)

17.11, DEFAULT settings, `texteq` revoked: `permission denied for function texteq`; the plan holds
`Memoize`, `Cache Key: tv.i, tv.tx`. The record here lacks `texteq` and the statement passes. The same
for UPDATE … FROM, DELETE … USING, INSERT … SELECT, a merged column, and every type asked.

**R2. An outer query's DISTINCT aggregate of two or more arguments, written in a FROM subquery of a
sublink** (rule i; it predates the card, which claims every function). `for_each_with_subqueries`, which
`select_equalities` uses, enters a subquery's roots and not its FROM.

    SELECT a, (SELECT q.c FROM (SELECT string_agg(DISTINCT u.d, ',') AS c) q) FROM u GROUP BY a

17.11, default settings: denied `texteq`. The record holds `string_agg` and `int4eq` alone. §5.1 already
asks for it ("each argument of an aggregate call written with DISTINCT and two or more arguments").

| Set, all of the gate's own | Compared | Missing at C-2v | Missing here | With the trial |
|---|---|---|---|---|
| g1: hidden outer columns, FULL and other USING joins, conversions, forms of the grammar in statement, CHECK, generated column and body | 3,742 | 1,270 | 111 (107 R1, 4 R2) | 0 |
| g2: aimed at R1 and R2; two merged keys; arrays of 16 types | 627 | 435 | 149 (144 R1, 5 R2) | 0 |
| g3: random, FROM subqueries inside every expression | 3,836 | 553 | 0 | 0 |
| rw: rows for the repair, default settings only | 15 | 14 | 13 | 0 |

g1 to g3 were asked under the drafter's five planner settings. The trial (`fixpatch.py`, on a scratch
copy) walks `push_from_entries` in both places; no record loses a function by it. The suite, the cost
and the stack were NOT run on the trial. Any other form is as good if the counts are.

**R3. Rows,** 17.11's answers first; `set/rw.in` with `out/rw1.def.pg` can serve.
- R1: below a FROM, one each of WHERE, LIMIT, GROUP BY, VALUES, a second UNION ALL arm and a join's
  second item; one of them as an UPDATE. R2: in the select list, HAVING and ORDER BY.
- Four mutants of the present code are wrong and pass both privilege binaries. A row for each; 17.11
  needs the function in all four:
  - G-NEGATOR-OF-OP-ALONE (no negator for ANY and ALL): `NOT (tx ~ ANY (ARRAY['a', 'b']))`, `textregexne`.
  - G-ANY-OF-EQUALITY-ALONE (class 4 for `=` alone): `a >= SOME (SELECT max(CASE WHEN t.b IS NULL …) …)`.
    The row there is, `a < ANY (… WHERE u.d = 'x' LIMIT 9)`, compares text itself, so `texteq` is in the
    record without class 4.
  - G-FROM-FIRST-ITEM (only the first item of a FROM list is entered): `IN (SELECT DISTINCT q.x FROM u,
    (SELECT CASE WHEN t.b IS NULL THEN 1 ELSE 2 END AS x) q)`.
  - G-VALUE-SUBQUERY-ROOT-ONLY (a subquery in a subquery of the output): `(SELECT max(u.a) FROM u WHERE
    u.a = (SELECT CASE WHEN tv.tx IS NULL THEN 1 ELSE 2 END)) AS y`.

## The points asked

1. **Missing:** R1 and R2. Neither the author nor the implementer asked a FROM subquery inside a
   subquery of an output column (GAPS_FAR's third row stops one step before it), nor an outer query's
   aggregate in one. Asked here with nothing missing: outer columns below 23 kinds of nesting inside the
   ANY itself; USING and NATURAL of all kinds with an expression in each copy, two and three joins, two
   merged keys; DISTINCT, UNION, EXCEPT and WITH TIES below INSERT's and a set operation's conversion,
   unknown literals, VALUES; LIMIT and OFFSET conversions; the admitted operator and function forms
   negated, in a CHECK, a generated column and an SQL body; EXISTS over `NOT (a <> b)` and over OR; joins
   on LIKE, `~`, `@>`, `?`, `^@`.
2. **Recorded and not needed, added by the card:** 240 of g1's 3,742 and 34 of g2's 627: class 4 (most of
   them FULL joins' merged columns, or an output below an outer join) and negators of expressions 17.11
   does not negate. The card states both kinds and its open point 1 accepts them. An upper bound: "not
   needed" is under the settings asked. 15 of g1 lose the coerced type's equality, as class 2 says.
3. **C-2-SPEC-6-F1: closed. C-2l-F2: closed. C-2g:** its sweep's work is done by these generators, but it
   should close with the rework, not before.
4. **Tests.** GAPS_FAR is right and needed: without it OWN-ITEM-SUBQUERY-UNSEEN survives. Seven of the
   card's 24 mutants run again on the final tip, all caught by the test named. OWN-MERGED-BY-NUMBER,
   called equivalent: 120 statements of mine with two merged keys that have the same number in different
   entries give the same records; no difference found. G-TIES-OUTERMOST-KEYS is equivalent too, as one
   query has one ORDER BY. The other four survivors are R3's.
5. **Cost and stack: as claimed.** User CPU, least of 7 interleaved, 11 shapes of my own, base -> tip:
   2,000 INs 0.233 -> 0.213 s, 14 INs deep over a wide leaf 0.201 -> 0.210, 9,000 reads 0.438 -> 0.460,
   1,500 TIES keys 0.089 -> 0.085. Stack the same to 8 KiB in release and debug on 7 shapes. Both on the
   implementer's binaries, whose records for my sets are byte for byte those of my own build of the tip.
   The host was shared.
6. **Scope:** six files, all in Touch only. No `unsafe`, `unwrap`, `expect` or panic outside tests.
   Acceptance, on a fresh clone: 1 to 7 and 9 to 11 pass (12 result lines, 50 passed); 8 passes in 98 s
   on the second try. The first ended with rc=124, the line's own 300 s limit, on a target directory with
   no release dependencies and a host at load 74 to 99; the second had what the first had built.
   Comments: one is not true as it stands, `outer_columns`' "the columns below it count too" (R1).

NIT: `priv.rs`'s module comment has one line of 120 characters.

**Before C-5:** the rework. The chain C-2x to C-2z on this tip can go on; it takes the repair by a merge.

**The gate run:** the scaffold's fresh-gate.sh (taken at 9c7dcbe1, the same file at the base below).
`fresh-gate: base 097efb725054d0f55b31e291cf28854c48e211fc`; last line `GATE EXIT=0`. It is the second
run: the first was killed by the session's two-hour limit, with no failure and no `GATE EXIT`, and the
second used its target directory.

**Not run:** the other 17 card mutants on this tip; the 2,467,921 saved statements; parallel plans and
tables of other sizes; prepared statements with parameters on 17.11; the author's sets again.
