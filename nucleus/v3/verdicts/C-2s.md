Card: C-2s
Class: core
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: nv3-C-2s-regate-1 (Claude Code session 5e6d3474-ff43-49ce-b854-dd92e4533aa7, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code)
Date: 2026-12-22
Gate-exit: GATE EXIT=0
Commit: 81c765a846fc211f2c89f2a0ecb65fdcc24e5af1
Mutants: CARD-NUMBERS-COMPARED-AGAIN -> t_subquery_twice, CARD-ALIASES-SKIPPED -> t_subquery_twice, CARD-RELATION-SKIPPED -> t_subquery_twice, CARD-OUTER-AS-INNER -> t_subquery_twice, CARD-NOT-ONE-TO-ONE -> t_subquery_twice, NOT-ONE-TO-ONE-BACK -> t_subquery_twice, LOCK-MODE -> t_subquery_twice, LOCK-NONBLOCK -> t_subquery_twice, ORDER-PRESENCE -> t_subquery_twice, SETOP-RIGHT -> t_subquery_twice, ITEMS -> t_subquery_twice, KEY-OUTPUT -> t_subquery_twice, KEY-GROUP -> t_subquery_twice, KEY-ORDER -> t_subquery_twice, OFFSET -> UNCAUGHT (gap: section 3), VALUES-CELLS -> UNCAUGHT (gap), VALUES-ROWS -> UNCAUGHT (gap), SETOP-FIRST -> UNCAUGHT (gap), SETOP-COUNT -> UNCAUGHT (gap), FROM-COUNT -> UNCAUGHT (gap), GROUP-PRESENCE -> UNCAUGHT (gap), KEY-ADDED -> UNCAUGHT (gap), LOCK-WAIT-NOT-MERGED -> UNCAUGHT (gap), LOCK-NOT-PUSHED-DOWN -> UNCAUGHT (gap), INNER-OUTER-BY-NUMBER -> UNCAUGHT (no answer changed: section 5), LOCK-PUSHED-STAYS -> UNCAUGHT (no answer changed), LIMIT-PRESENCE -> UNCAUGHT (equivalent), VALUES-OUTPUTS -> UNCAUGHT (no answer changed), COMMON-TYPES -> UNCAUGHT (no answer changed), HAS-AGGREGATE -> UNCAUGHT (no answer changed), ITEM-COUNT -> UNCAUGHT (no answer changed), JOIN-COUNT -> UNCAUGHT (no answer changed), ATTNO -> UNCAUGHT (no answer changed), COLUMN-NAME -> UNCAUGHT (no answer changed), KEY-ADDED-COUNT -> UNCAUGHT (no answer changed), SUBQUERY-OUTPUTS -> UNCAUGHT (no answer changed), OWN-KEY-RAW -> UNCAUGHT (no answer changed), CHECK-LIST-RAW -> UNCAUGHT (no answer changed), DENIES-ANY-OPERATOR -> UNCAUGHT (equivalent: section 5), EMPTY-QUERY-PANICS -> UNCAUGHT (guard never reached: section 5)
Followups: C-2s-F8

Verdict on rework 1, `862222f4..81c765a8`. R1 is closed and no two different subqueries
were held for one. Two defects: R2, the comparison takes 2^depth time; R3, statements that
17.11 and the base bind are refused. Ten test rows are owed (section 3).

From the first gate (862222f4, on 2ef64f88) stands all it judged but R1; `bind/expr.rs` is
unchanged since, confirmed. Evidence: `~/.cache/nv3-review/gate-C-2s-2/`.

## 1. R2: the comparison is exponential in the nesting depth

`Pairs::keys` (`src/statement.rs`) compares the expression keys of ORDER BY and GROUP BY
for `written_alike`, and when that fails compares the same keys again as `added`. That is
two recursions a level. With T(x) = x wrapped 18 or 20 times in `(SELECT 1 ORDER BY x)`:

    SELECT T(t.a + 0), .. T(t.a + 7) FROM t GROUP BY t.a, T(t.a + 8), .. T(t.a + 15)

| items x keys, depth | bytes | tip | base | 17.11 |
|---|---|---|---|---|
| 1 x 1, 20 | 861 | 0.45 s | 0.01 s | |
| 8 x 8, 16 | 5,439 | 1.63 s | 0.02 s | |
| 8 x 8, 18 | 6,079 | 6.50 s | 0.02 s | 1.8 ms |
| 8 x 8, 20 | 6,719 | 27.77 s | 0.02 s | 1.6 ms |

Release build, whole process for the binder (`tw2.txt`), 17.11 in `set/out/tm.out`. All of
these bind on 17.11, base and tip. Two more levels cost four times as much; so do twice the
items and keys. The same with a FROM, with LIMIT, and with GROUP BY keys in the subquery. Towers
in WHERE, FROM, HAVING, BETWEEN and IN lists are linear.

The repair is small. A build that skips `written_alike` and decides by the numbers alone
takes 0.02 s for the last row (`cf.txt`) and gave the tip's answer on every statement of
h3, k0, kk1, kk2, j1, gany, ggroup and glimit (`last.txt`). It is evidence, not a patch.

Second, smaller: `numbered` is done anew for every pair, k^2 for k keys. 40 items x 40 keys
with 200 ORDER BY keys each (138 KB) take 4.0 s, base 0.23; with 400 (282 KB) 16.9 s, base
0.45. The rework should number a subquery's keys only after the cheap comparisons, or once.

**Owed**: each key pair compared a bounded number of times a level, and a count or cost row
on the tower above, crossed items x keys, that fails with the present code.

## 2. R3: 17.11 and the base bind, the tip refuses

    SELECT (SELECT 1 FROM (SELECT t.a) s LIMIT 1) FROM t
      GROUP BY (SELECT 1 FROM (SELECT t.a) s LIMIT 1::int8)

is 42803 at the tip. The base did not look into a FROM subquery, so it bound these. The
brief's "must be zero" is not: 26 of the 176 statements of `j1` and 10 of 180,000 random
pairs (`r3.txt`). In a subquery whose outer column is in a FROM subquery or VALUES, these
spellings are one tree in 17.11 and two here:

- `int8(t.a)` and `t.a::int8`; `coalesce(t.c, 1)` and `coalesce(t.c, 1::int8)`;
  `LIMIT 1` and `LIMIT 1::int8`, the same for OFFSET; `LIMIT 1` and `FETCH FIRST ROW ONLY`
- `IN (1)` and `= 1`; `NOT IN (1)` and `<> 1`; `IN (1, 2)` and `= ANY (ARRAY[1,2])`
- `IN (SELECT ..)` and `= ANY (SELECT ..)`; `NOT IN (SELECT ..)` and `NOT (.. IN ..)` or
  `NOT (.. = ANY ..)`
- `CASE` without ELSE and with `ELSE NULL`; `IS NOT DISTINCT FROM` and `NOT (.. IS
  DISTINCT FROM ..)`

It fails closed. RESULT.md and the C-2m-F4 row call them "refused here and at the base";
for these places that is false. **Owed**: repair them, or a ruling by the orchestrator, in
the card, that takes this regression into C-2m-F4 (which closes before C-5). I do not rule
it: it is behaviour the card said would not change.

## 3. Rows owed for the comparison's own fields

`bind_surface` stays green with each of these checks taken out. All but the last then bind
statements that 17.11 refuses, the worse error (`mut3.txt`, `mut4a.txt`, `mut5.txt`,
`mut7.txt`). The code is right; no test holds it. Pairs X, Y for
`SELECT DISTINCT X FROM t ORDER BY Y`, or of that kind:

- OFFSET: `(SELECT (t.c - 2) OFFSET '1')`, `(SELECT (t.c - 2) OFFSET $1)` (GROUP BY, HAVING)
- VALUES-CELLS: `(SELECT 1 FROM (VALUES (1), (2)) s)`, `(.. (VALUES (2), (1)) s)`
- VALUES-ROWS: `(VALUES (t.a), (1))`, `(VALUES (t.a), (1), (t.a))` in FROM
- SETOP-FIRST: first arm `u y JOIN u w`, first arm `u w JOIN u y`, both reading `y.a`
- SETOP-COUNT: `EXISTS (SELECT 1 UNION SELECT 1)`, the same with a third arm
- FROM-COUNT: `EXISTS (SELECT 1 FROM u)`, `EXISTS (SELECT 1 FROM u, t x)`
- GROUP-PRESENCE: `EXISTS (SELECT 1 FROM u)`, `EXISTS (SELECT 1 FROM u GROUP BY a)`
- KEY-ADDED: `(SELECT 1 FROM u ORDER BY count(*))`, `(SELECT 1 FROM u ORDER BY count(a))`
- LOCK-WAIT-NOT-MERGED: `FOR UPDATE SKIP LOCKED FOR SHARE NOWAIT`, `FOR UPDATE NOWAIT`
- LOCK-NOT-PUSHED-DOWN: a lock on a FROM subquery (kk1 changes one answer)

## 4. What was measured and is right

- **R1.** The first gate's 420,000 (gany, gdml, glimit, gjoin, ggroup): 0 that 17.11 and
  the base bind and the tip refuses, 0 that both refuse and the tip binds, 0 panics. The
  first verdict's section 1 statements are rows of `t_subquery_twice`, which passes.
- **Two for one.** 186,000 pairs of my own generator, seeds 1, 7119, 7219, 7319, 7419,
  one change each of 20 kinds, and 145 pairs by hand with their mirrors (`h3`, `h4`):
  0 different subqueries held for one. What binds here and is refused there (263 and 10)
  is 42702, C-2o-F6, older and not the comparison. By `j1`: `LIMIT '1'` with `FETCH FIRST
  ROW ONLY` is one tree here, ruled E-5.
- **Fields not read** (levels, columns, group columns, lock lists, the column clause): each
  is implied by what is read, but only while the slice refuses column alias lists, TABLESAMPLE,
  ONLY, LATERAL, WITH, DISTINCT ON, windows and the like (all refused in `m0`). C-2s-F8.
- **The map** is one to one both ways and kept over the whole pair. An entry left from a
  failed attempt can only refuse.
- **E-6.** Right in the select list, HAVING, ORDER BY, under CASE and IS NULL, and with
  merged columns on the left. `<> ALL`, another left or right side, and a NOT IN key for an
  IN item are refused as in 17.11. NOT IN lists over an IN list bind at the base too
  (C-2m-F4). Narrower, at the base too: `NOT (a IN X)` against `a NOT IN X`.
- **Equal trees.** Every statement that binds at base and tip has the same tree but for the
  two new fields: 0 others in the first gate's five, l1, l2, l2e, l3, r1, mx and all of mine.
  The five sets l1 to r1: 0 bound here and refused there, 0 refused here alone.
- **Stack.** `parse::MIN_STACK`'s known worst is 2,357 KiB release and 8,440 debug, the same
  at base and tip. Towers of comparisons need at most 327 KiB release, 1,511 debug. Length
  does not recurse: 4,000 UNION arms, 9,000 operators and 5,000 rows bind on 512 KiB.
- **API.** The surface lint passes. No derived `==` on `Expr`, `Rte`, `SortKey` or a query is
  used in `src/` outside the derives, so the new fields change no answer.

## 5. Mutants

- Each on a fresh extract of the crate; the pristine source passes 17 before and after.
- "No answer changed" in the header is measured, not proved: on h3 (512) and k0 (6,000) for
  all, and kk1 (45,000) or h4 (34) for most. By reading, ITEM-COUNT, JOIN-COUNT, HAS-AGGREGATE and
  KEY-ADDED-COUNT are implied by another check, and LIMIT-PRESENCE by `option`.
- **EMPTY-QUERY-EQUAL's guard**: an assertion in its place never fired on h3, k0, kk1, kk2,
  j1, gany, ggroup, glimit. By reading no statement reaches it: the entry taken out during a
  walk is never inside the item walked. Right to keep; it fails closed.
- **DENIES-ANY-OPERATOR** is equivalent: the operator follows from the types compared next.
  0 answers changed on h3, k0, gany, ggroup, glimit, kk1, kk2.

## 6. Gate run and scope

- Scaffold's `fresh-gate.sh` of bbdd3d4b, once: commit 81c765a8, base bbdd3d4b, last line
  `GATE EXIT=0`. Its stderr holds one line, `sh: 0: getcwd() failed`.
- Four files changed, all in Touch only.
- Its checkout `/tmp/tmp.K8vwaCRLb1` is still there: the tool harness refused the `rm -rf`.
- Not run: the implementer's own 2.4 million saved statements; the first gate's 38 mutants.

## Follow-up

**C-2s-F8** (P; not a fault today; not before C-5). The card that admits a column alias
list, TABLESAMPLE, ONLY, LATERAL, a WITH, DISTINCT ON, aggregate ORDER BY or a window must
extend `Pairs` with it: `Rte.columns`, for one, is not compared, so two subqueries that
differ only there would be held for one.

C-2s-F5 closes with this card once the rework is right.
