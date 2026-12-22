Card: C-2s
Class: core
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: nv3-C-2s-gate-1 (Claude Code session c17fe5f4-1800-4b94-8056-46a2cf9d106e, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code)
Date: 2026-12-22
Gate-exit: GATE EXIT=0
Commit: 2ef64f886bf0203dc5e84fb7bb6b33ebd9f97cff
Mutants: 1 PLACE-WRITTEN -> t_aggregate_place and t_aggregate_level and t_limit_scope, 2 PLACE-NOT-KEPT -> t_aggregate_place and t_aggregate_level, 3 PLACE-NEVER-CLEARED -> t_aggregate_level, 4 NO-LEVEL-KEEPS -> t_aggregate_place, 5 LIMIT-HAS-LEVEL -> t_aggregate_place, 6 VALUES-HAS-LEVEL -> t_aggregate_level, 7 ON-KEEPS-ITS-OWN -> t_aggregate_place and t_aggregate_level, 8 ON-IS-INNER -> t_aggregate_place, 9 VALUES-CALL -> t_aggregate_level, 10 NO-LEVEL-OPEN -> t_aggregate_level, 11 ORDER-REFUSES-OUTER -> t_aggregate_level, 12 ORDER-REFUSES-VALUES -> t_aggregate_level, 13 FLAG-WRITTEN -> t_aggregate_place and t_aggregate_level and t_bind_surface, 14 NESTING-IGNORED -> t_aggregate_place and t_aggregate_level and t_bind_surface, 15 FROM-UNWALKED -> t_aggregate_level, 16 FROM-JOIN-UNWALKED -> t_aggregate_level, 17 FROM-IN-FROM -> t_aggregate_level, 18 FROM-NOT-RESTORED -> t_aggregate_level, 19 ARMS-UNWALKED -> t_aggregate_level, 20 PARENTHESES-UNWALKED -> t_aggregate_level, 21 NOT-IN-NAMES-EQ -> t_aggregate_level, 22 IN-NAMES-NE -> t_aggregate_level, 3b NOT-DROPPED -> t_aggregate_level, NESTING-AFTER-REFUSAL -> t_aggregate_level and t_bind_surface, NESTED-BY-NODES -> t_aggregate_level, FROM-FAULT-LOST -> t_aggregate_level, COUNT-KEEPS-NO-PLACE -> t_aggregate_place and t_limit_scope, G1 EXISTS-NO-CLAUSE -> t_aggregate_level, G2 SCALAR-NO-CLAUSE -> t_aggregate_place and t_aggregate_level and t_limit_scope, G3 ANY-NO-CLAUSE -> t_aggregate_level, G4 IN-NO-CLAUSE -> t_aggregate_level, G5 NESTED-STRICT -> t_aggregate_place and t_aggregate_level and t_bind_surface, G6 UNPLACED-OUTERMOST -> t_aggregate_place and t_aggregate_level and t_bind_cost_counts and t_bind_surface, G7 PLACED-BY-COLUMNS -> UNCAUGHT (equivalent: section 6), G8 FROM-WITHOUT-GROUP-COLUMNS -> UNCAUGHT (equivalent: section 6), G8b FROM-WITHOUT-KEYS -> t_aggregate_level, G9 NOT-IN-FIRST-ONLY -> t_aggregate_level, G10 PLACE-ONLY-FIRST -> t_aggregate_level
Followups: C-2s-F5

One defect, R1, of D-5. Everything else judged is right. Evidence:
`~/.cache/nv3-review/gate-C-2s/` (`set/` the statements, `set/out/` the answers of
17.11, the base and the tip, `mut.txt`, `cost.txt`, `fresh.out`).

## 1. R1: a GROUP BY expression with a FROM subquery in it, written again, is refused

17.11 and the base both run these. The tip refuses each, 42803 `column "t.b" must appear
in the GROUP BY clause or be used in an aggregate function`:

- `SELECT (SELECT 1 FROM (SELECT t.b) s) FROM t GROUP BY (SELECT 1 FROM (SELECT t.b) s)`
- `SELECT count(*), EXISTS (SELECT 1 FROM (SELECT t.b) s) FROM t GROUP BY EXISTS (SELECT 1 FROM (SELECT t.b) s)`
- `SELECT (SELECT 1 FROM (VALUES (t.a)) s) FROM t GROUP BY (SELECT 1 FROM (VALUES (t.a)) s)`
- `SELECT count(*) FROM t GROUP BY (SELECT 1 FROM (SELECT t.b) s) HAVING (SELECT 1 FROM (SELECT t.b) s) = 1`
- the same with `ORDER BY (SELECT 1 FROM (SELECT t.b) s)`
- `SELECT (SELECT 1 FROM (SELECT t.b) s), (SELECT 1 FROM (SELECT t.b) s) FROM t GROUP BY 1`
- `SELECT (SELECT 1 FROM (SELECT t.b) s) + t.a FROM t GROUP BY (SELECT 1 FROM (SELECT t.b) s), t.a`
- each of them in an INSERT's source, an UPDATE's SET, a RETURNING.

**Cause.** `Expr::same_node` compares the subqueries of two nodes with `==`, and a bound
subquery names its FROM items by range-table index. The second writing of a subquery has
entries of its own, so the two are never equal. The base went on into the subquery and
did not look at its FROM subqueries, so it found nothing and bound. D-5 now looks, and
finds `t.b`, which only the whole expression groups. PG17 compares each Query with its
own range table (`equal`), and stops at the match.

**Size.** 4,035 of 420,000 random statements of mine are bound by 17.11 and the base and
refused by the tip; each has a GROUP BY expression that holds a FROM subquery and is
written again. No other statement was found that both bind and the tip refuses: 0 of
4,680 joins with merged columns (`mx`), 0 of the card's five sets, whose generators never
write a key twice. The implementer's claim "nothing that 17.11 and the base both bind is
refused" is true of those sets only.

**What the rework owes.**
- The grouping check takes two subqueries for the same when their queries are equal with
  the entries each one added to the range table compared too, not their numbers.
  A column of a query outside the subquery keeps its number.
- **The aliases count.** `SELECT (SELECT 1 FROM (SELECT t.b) s) FROM t GROUP BY (SELECT 1
  FROM (SELECT t.b) r)` is 42803 on 17.11 and must stay refused. An answer that skips
  FROM subqueries under a key-like expression would let it, and Goal's row 6, bind.
- The comparison must not read an entry whose query D-5's walk has taken out.
- Rows for the statements above, and a mutant for each half (numbers, aliases).
- Its cost must stay reasonable: many select items crossed with many keys
  (`cost.py`, "keys x from-sub").

## 2. The class (brief 1): right

- **Refused by 17.11, bound here, with an aggregate as the cause: none.** 420,000 random
  statements of my own generator (`rg.py`, seeds 7001 to 7005, one to five deep: any
  clause; DELETE, UPDATE and INSERT; LIMIT and OFFSET over SELECT, VALUES, set operations
  and parentheses; joins with ON, USING and FULL; repeated group keys; `excluded`). The
  base bound 9,345 that 17.11 refuses, the tip **0**. No panic.
- The card's five sets, re-asked with my own builds: the counts are RESULT.md's
  (47, 2,730, 100, 25,986 and 4,336 differences), 0 bound that 17.11 refuses.
- **Levels and has_aggregate.** For 12,919 statements that both bind (7,000 and more of
  them refused by the base) I compared 17.11's parse trees (`debug_print_parse`): the
  `hasAggs` of each query with a FROM clause, and the query that owns each aggregate,
  named by first alias. **12,919 of 12,919 agree**, ON CONFLICT included.
- **Older statements that bind here and not on 17.11: 251 of `mx`,** all with the base's
  answer, no aggregate the cause, all of C-2k-F7, which is already due before C-5:
  - an expression key met inside a subquery: `SELECT (SELECT a + 1), count(*) FROM t JOIN u
    USING (a) GROUP BY a + 1`;
  - a FULL join's merged column: `SELECT (SELECT a), count(*) FROM t FULL JOIN u USING (a)
    GROUP BY a`, also with `GROUP BY t.a, a`;
  - new to that row, a merged column adjusted to another type, in a LEFT join too:
    `SELECT (SELECT a), count(*) FROM t LEFT JOIN (SELECT c AS a FROM t) u USING (a) GROUP BY a`.
  Each also through a FROM subquery. 17.11 asks for an expression key only outside the
  subqueries. The orchestrator should add the third form to C-2k-F7's row.
- I read the test's place column against `check_agglevels_and_constraints`: it agrees.

## 3. Level.place (brief 2): no stale place is read

- **Writes:** `push_level`, the ON, ORDER BY and VALUES-count levels (`None`);
  `keep_place`, from `bind_subquery` and the call named VALUES; `bind_count`.
  **One read,** in `bind_function`, of the level the aggregate belongs to, when that level
  is outside the current query or the clause opens none.
- An aggregate can belong to a level outside its query only from inside a subquery of one
  of that level's clauses, and `keep_place` has written there just before, `None`
  included. Between that and the read nothing writes the same level: every query inside
  writes its own, a join's ON its FROM clause's level, and VALUES or a set operation's
  counts none.
- The reopened level carries its last clause's place, and `bind_count` overwrites it
  before each count, so it is not read. `bind_counts` gives a set operation no level.
  A FROM subquery's empty level has `None`, and nothing can belong to it.
- RETURNING, SET and ON CONFLICT pass their own clause; a subquery's select list is
  bound as a select list again.
- After a failure: each bind makes a new `Binder`. 2,709 pairs `first; second` in one
  text, 2,396 with a first that fails: the second has its own answer, or the same tree
  hash, in all 2,709.

## 4. Nesting judged once (brief 3), E-1 (brief 4)

- The departure is right: nesting by level before the body's refusal is 17.11's order,
  and `holds_aggregate` has no other use. Mutants NESTING-AFTER-REFUSAL and
  NESTED-BY-NODES fail.
- **E-1: accepted.** I took the statements from the sets again: 57 (39, 5, 13) and l3's
  two. 17.11, the base and the tip each refuse all 59. In my own sets 3,342 more have
  17.11's words at the base and others at the tip; all three refuse every one. Some are
  R1 meeting a second fault; the others I read are E-2, E-3 or the call named VALUES.
- What fails E-1's condition is section 1.

## 5. D-5 (brief 5)

- **Back in the table on every path:** the query is put back before `checked?`, and a
  fault of a nested walk, a comparison's included, comes through `checked`. The loop has
  no other way out while a query is out. FROM-NOT-RESTORED and FROM-FAULT-LOST fail.
- **Time:** each entry is walked once a call. 36 shapes (ten grouped levels of 1,200
  columns, 400 select items by 400 keys, 400 union arms, joins or HAVING subqueries) take
  0.01 to 0.09 s at base and tip alike (`cost.txt`).
- **Stack:** the least stack that binds each shape is the same at base and tip: at most
  279 KiB in release, 1,111 KiB in debug (four shapes). The walk stays inside the bind
  step's own peak, far below the parse step's 2,358 and 8,443. I did not measure the
  18.9 KiB of the walk alone.

## 6. Row 3b, c312480e, mutants (brief 6 and 7)

- 3b holds the NOT: NOT-DROPPED fails `t_aggregate_level`. The change to the row is right,
  since the binder has no `Not` node there.
- c312480e fails `t_aggregate_level` alone, on the DETAIL and HINT of one new row.
  `src/` is one tree object at it and at the tip, e28198ff.
- 37 mutants, 35 killed. The pristine source passes before and after. The two others
  change nothing: G7, since where a nested aggregate decided the level the call is refused
  already; G8, since a plain grouping column is among the keys too (without both, G8b,
  the test fails).
- They ran one after another on one extract, the source restored each time, not on an
  extract each: the machine rule allows one cargo job.

## 7. Gate run and scope

- Scaffold's `fresh-gate.sh` of bbdd3d4b, once: `fresh-gate: commit 2ef64f88…`,
  `fresh-gate: base bbdd3d4b…`, each STEP EXIT=0, last line `GATE EXIT=0`. Its stderr
  holds one line, `sh: 0: getcwd() failed`.
- Five files changed, all in Touch only. No `unsafe`, no new non-test `unwrap`, `expect`
  or `panic!`. Acceptance lines 9, 10 and 11 pass as written. Lines 1 to 8 I did not run
  verbatim: the fresh gate covers their steps, and `bind_surface` gives 16 passed.
- NIT: D-8 and Work 4's "must be 0" are wider than what was measured (E-1, ruled).
- 92 statements `INSERT … SELECT sum(…) UNION …` run on 17.11 and are 42804 here: C-2n-F7,
  older, fails closed.

## Follow-up

**C-2s-F5** (P; predates the card; fails closed; not before C-5). The rest of R1's cause:
a subquery with a FROM clause, written twice, is not one expression. `SELECT (SELECT t.b
FROM u) FROM t GROUP BY (SELECT t.b FROM u)` is 42803 here, and `SELECT DISTINCT (SELECT 1
FROM u) FROM t ORDER BY (SELECT 1 FROM u)` 42P10; both run on 17.11. R1's comparison closes
the first if it reads relations as well as subqueries; `Expr::same_as`, which DISTINCT uses,
needs the same. The rework may take it, and then this row closes with the card.
