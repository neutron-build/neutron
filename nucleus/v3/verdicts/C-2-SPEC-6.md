Card: C-2-SPEC-6
Class: spec
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: C-2-SPEC-6 second gate, of rework 1 (Claude Code session 3018a538-a7af-4cb2-872a-6f9b8ed7c72a, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the text, and is not the first gate)
Date: 2026-12-24
Gate-exit: GATE EXIT=0
Commit: f297adbd509487143694fac961e47d3bb9a7af24
Mutants: n/a
Followups: C-2-SPEC-6-F1, C-2-SPEC-6-F3

Rework 1 repairs S1, S2 and S3 of verdict 3ea0eac5, and its text closes C-2-SPEC-6-F2. What C-5 will be
written on, §1.1, held in every statement asked. Three clauses about refusals and about where 17.11
hashes a list are a little wider than the truth; none lets anything through or changes what C-5 does, so
they are one follow-up, F3, and not a second rework. What the first verdict found right and the eight
lines do not touch was not judged again.
Evidence: `~/.cache/nv3-review/gate-C-2-SPEC-6-2/` (`out/g2.txt`, 17.11, one container; `out/g2.tip`,
160 lines through C-2u's tip cdd6a850, built from an extract of its commit).

## The points

**1. The changed sentences.**
- **§1.1, Evaluation: right, and no wider than what was asked.** 81 statements. The five shapes of S1, each
  as a select item, WHERE, ON of an inner and of a left join, and HAVING: the select items evaluate as
  the rule says (1, 22012, 2, 1, 2), the other clauses never call `v` and never divide. A constant that
  decides: `v(1) = 1 OR true`, `OR 1 = 1`, `AND false`, the same under NOT, under CASE and inside an
  outer AND, 0 calls; `AND true`, `OR false`, `OR NULL`, `AND NULL`, 1. A constant that fails: 22012
  after a column or before the constant that decides (`1/0 = 1 AND false`), and not after one that
  decides (`false AND 1/0 = 1`, `a = 5 AND false AND 1/0 = 1`, `true OR 1/0 = 1`, `coalesce(1, 1/0)`,
  `CASE WHEN false THEN 1/0 END`, `1 BETWEEN 2 AND 1/0`), in WHERE as in a select list. The bound tree's
  own order of terms is the first gate's evidence and was not evaluated again.
- **§1.3, Order: right for the two nesting refusals** (point 2) and for the verdict's two statements;
  0A000 with the staged form before the fault or after it. One fault is outside the sentence, F3 (a).
- **§1.3, The stack: right.** 2,358 KiB, 2,342 KiB and 8,443 KiB stand under the statements of verdict C-2r's
  table (its lines 101, 102 and 136). Not measured again.
- **§2.6: right.** "A scalar's": an array value's length coercion is an array coercion, no plain call (§3.4).
- **§3.4: right.** The exception now agrees with the array rule two items below. Asked again:
  `NULL::int4[]::varchar(3)[]` against its two-step form → 42P10; `v::varchar(3)[]` of a string against its own
  runs. C-2-SPEC-6-F2's second half is closed.
- **§5.1, where a list is hashed, and §8 O-8.** 60 statements, each with `hashint4` and with `int4eq` revoked.
  Hashed: select and RETURNING lists, WHERE, ON of inner, left, right and full joins, HAVING, GROUP BY, ORDER
  BY, SET, ON CONFLICT's SET and WHERE, an aggregate's argument, one-row VALUES. Not hashed: LIMIT, OFFSET
  (a subquery's too), VALUES of two rows, `generate_series` in FROM, CHECK, a generated column. The tip records
  `int4eq` and `hashint4` in every one asked there that binds, a CHECK's and a generated column's included. Two
  clauses are too wide, F3 (b) and (c); in both the record is as strict as 17.11 or stricter.

**2. More than 64 open brackets behind an earlier fault: true on the tip.** With 65, 66 and 200 brackets
behind `SELECT a b c`, `SELECT FROM WHERE`, `SELECT )`, a staged form or `WHERE CURRENT OF`, in the same
statement or the next, closed or left open, `(`, `[` or `{`: 54001 with the nesting DETAIL. With 50, 63 and 64
the earlier fault answers, 42601 or 0A000. An unterminated string comes before the brackets (42601), and so
does an operator depth over 10,000 (54001 with the operator DETAIL), as the sentence orders them.

**3. The other sentences.** None became false. §1.3's paragraph on the token pass is what F3 (a) has to agree
with; the Changelog's two additions say what changed.

**4. Mechanics.** On a clean clone Acceptance lines 1 to 8 pass (105 and 64 lines against the base, sha256
38ac09ab…5230, the same as the author's file); the rework is 8 lines for 8 in the one file, one commit on the first
verdict. Line 9 is the fresh gate by the scaffold's own `fresh-gate.sh` (scaffold
36b96745e54108a6483b6a17068b4055bd11037f): commit
f297adbd509487143694fac961e47d3bb9a7af24, base 36b96745e54108a6483b6a17068b4055bd11037f, every step EXIT=0, last line
`GATE EXIT=0`.

## Follow-ups

**C-2-SPEC-6-F1** (tier R; before C-5) stays open as its row has it: the record lacks the negators of
calls in a CHECK constraint, a generated column and an SQL body. §5.1 states the rule rightly.

**C-2-SPEC-6-F2** is closed by this text, both halves.

**C-2-SPEC-6-F3** (tier P; text only; with C-2-SPEC-7). Three clauses to narrow.
- (a) §1.3, Order: "any other gives 0A000 if a staged form … stands anywhere in the query string's tokens". Not
  where the parser stops at an END (`parse`'s `Ok` arm, which looks for no staged form):
  `SELECT a FROM t END; SELECT a FROM t FOR NO KEY UPDATE` and `COMMIT END; …` give 42601
  `syntax error at or near "END"` on the tip. With the staged form first it is 0A000, as written.
- (b) §5.1: 17.11 hashes a list in "a VALUES list of one row". Only where it pulls the row up:
  `VALUES (length(random()::text) IN (1, …, 9))`, the same in FROM, and an arm of
  `VALUES (length(now()::text) IN (1, …, 9)) UNION ALL VALUES (true)` ran with `hashint4` revoked. The row of
  an INSERT is hashed, volatile or not. The reverse for "an argument of a function in FROM": of an SQL function
  that 17.11 inlines there it is denied `hashint4`.
- (c) §5.1's "where the record holds the functions all the same" and O-8's pair with `generate_series`: a function in
  FROM does not bind here (0A000, §4 `set-returning functions in FROM`), so there is no record. The pair
  belongs with those that do not bind, by verdict C-2j's rule; a test written from O-8 would fail on it.

## Not run

The stack figures, the 42 mutants, the evaluation of the bound tree by the rule, and a release build.
