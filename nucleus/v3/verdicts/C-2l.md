Card: C-2l
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: nv3-C-2l-gate-1 (Claude Code session 792ed4be-8e06-499c-9b5a-e52caa719640, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor any commit of the branch)
Date: 2026-12-20
Gate-exit: GATE EXIT=0
Commit: d7c9cf34b6747a0b45dee87de0f2b43022bd4eb2
Mutants: 1 GROUP-KEY-RECOPIED -> t_bind_cost_nodes and t_bind_surface, 2 GROUP-KEY-IDENTITY-IGNORED -> t_bind_names and t_bind_surface and t_priv_record, 3 GROUP-KEY-TYPE-FROM-ITEM -> t_priv_check and t_priv_record, 4 GROUP-KEY-EQ-UNRECORDED -> t_priv_check and t_priv_record, 5 GROUP-KEY-ITEM-VISITED-TWICE -> t_bind_cost_nodes and t_bind_surface, 6 GROUP-KEY-VISITED-AS-ITEM -> t_bind_surface and t_priv_record, 7 GROUP-KEY-PLACE-IS-PROJECTION -> t_bind_surface, 8 F2-1-GROUP-BY-REBINDS-SELECT-ITEM -> t_bind_cost_counts and t_bind_cost_nodes and t_bind_surface and t_priv_record, 9 F2-2-GROUP-BY-ITEM-UNKNOWN-UNRESOLVED -> t_bind_names and t_priv_check and t_priv_record, 10 F2-4-GROUP-BY-POSITION-REBINDS -> t_bind_cost_counts and t_bind_cost_nodes and t_bind_surface and t_priv_check and t_priv_record, 11 OWN-2-ALL-ENTRIES-WALKED -> t_bind_surface, 12 OWN2-A-NESTED-OUTERMOST -> t_bind_surface, 13 OWN2-B-SECOND-KEY-REBINDS -> t_bind_cost_nodes and t_bind_surface, 14 N4 UNCONVERTED-PASSES-CONVERSIONS -> t_bind_names, 15 N6 GROUPED-SAME-FIRST-CHILD-ONLY -> t_bind_names, 16 N7 PART-ARGUMENTS-NOT-MET -> t_bind_names, R1b GROUPING-EQUATES-NOTHING -> t_bind_names, G1 CHECK-SKIPS-ALL-WHEN-ANY-REFERENCE -> UNCAUGHT, G2 UNREFERRED-ITEMS-LOST -> t_bind_surface, G3 SECOND-KEY-VISITED-AGAIN -> t_bind_cost_nodes and t_bind_surface, G4 REFERENCE-GROUPS-NO-COLUMN -> t_bind_surface, G5 HAVING-AND-ON-NO-QUAL -> t_priv_record, G6 WHERE-LOSES-SIDE -> UNCAUGHT, G7 KEY-AND-ITEM-A-QUAL -> t_priv_record, G8 USING-COMPARISONS-LOST -> t_bind_names and t_priv_check and t_priv_record, G9 KEYS-WITHOUT-THE-REFERRED-ITEM -> t_bind_names
Followups: C-2l-F1, C-2l-F2, C-2l-F3, C-2l-F4, C-2l-F5

## Summary
The shape is right and does what the card asks. A GROUP BY item that is a
select item is a reference to it, the record keeps the type the key was bound
with, and the towers of nested grouped queries bind to exactly
`3 * depth + 2k + 2` nodes.

One thing got worse than the base: two subqueries that spell the same GROUP BY
differently, one by position and one by expression, are no longer equal
(C-2l-F1). It fails closed and needs a subquery without FROM. That is the same
class as C-2k-F7 (b), which was ruled a follow-up, so it is one here.

The comparison with PG also found a privilege gap that predates the card: a
SELECT DISTINCT whose output is coerced records the wrong equality (C-2l-F2).
It must close before C-5.

## Gate run
- `fresh-gate.sh` from a `--no-local` shallow clone of scaffold
  `4c073d4285a84eb8e2dc93a56dba73d436aa338e`, CPUWeight 10000,
  `CARGO_BUILD_JOBS=4`:
  - `fresh-gate: commit d7c9cf34b6747a0b45dee87de0f2b43022bd4eb2`
  - `fresh-gate: base 4c073d4285a84eb8e2dc93a56dba73d436aa338e`
  - `fresh-gate: checks passed (5188 files hashed in 1.58 s)`
  - `fresh-gate: 2 file(s) matched through their eol conversion`
  - every STEP `EXIT=0`, `enforcement-tests SKIPPED (no scripts/ or tools/
    change)`, 1311 tests passed, 0 failed, 1 ignored, last line
    `GATE EXIT=0`, rc 0.
- **Scope: ok.** Eight files, all in Touch only. No `unsafe`, `unwrap`,
  `expect` or panic macro is added under `src/`. Acceptance lines 5 to 8 were
  re-run here and pass; lines 1 to 4 are the runner's and the fresh gate's.

## Review (a sweep of every changed function)
- **The record.** `select_equalities` reads `ty` for a reference and the
  expression's type for an `Expr` key. `ty` is taken in `bind_select_inner`
  from the kept binding, before any output is coerced, and nothing writes it
  afterwards: `coerce_set_outputs`, `coerce_body_to_columns` and
  `coerce_null_leaves` touch the select list and the outputs only.
  - The coerced item still holds the item as bound below its cast, or is a
    constant or a parameter, which call nothing. So visiting it once loses no
    function.
- **The index.** A projection's index becomes a place through `places`, filled
  while the select list binds, so a wildcard before the item shifts it. Two
  keys on one item, an `Expr` key beside a reference, DISTINCT, and ORDER BY
  additions (kept in `order_by`, never in the select list) are right.
- **What the check skips.** Only a select item that a key refers to. Every
  other item, HAVING and ORDER BY is compared with every key. At the base that
  item was compared with its own copy, which was always equal, so nothing new
  binds.
- **`for_each_select_root`.** Each root is visited once: a referred item at the
  first key that names it, every other item in list order, then ORDER BY, ON
  and USING. The three walks go through it, and the places in
  `collect_body_roots` are the base's.
- **The comparison** is `is_grouped` through `grouped_same`. `same_as` stays for
  DISTINCT alone. The keys borrow local lists, never `self`.
- **Clause.** A referred item's columns now carry `Clause::GroupBy` where the
  base's copy carried `SelectList`. Nothing in `src/` reads that clause off a
  bound reference.

## Base, tip and PG 17.11
22,570 statements bound at the base and at the tip: the C-2k gate's 12,268,
the C-2k re-gate's 4,687, and 5,615 of this gate's own (positions, names,
wildcards, duplicate aliases, coerced set-operation arms up to four deep,
INSERT sources, HAVING, DISTINCT, ORDER BY).
- **Outcome and outputs:** they differ on 10, all of them C-2l-F1's shape,
  written by hand to look for it. PG 17.11 and the base bind all 10.
- **The record:** no relation entry, no function set and no check result
  differs. The order of first use differs on 537, ruled below.
- No statement panics.

**Denials, with PG as the judge.** 434 statements with a coerced leaf, each run
on 17.11 as a plain role once for each of 23 functions with EXECUTE revoked.
353 of them bind here. PG denies 1,145 times on those, and the tip's record
holds the function in all but one: `booleq` of an INSERT's `SELECT DISTINCT`,
which is C-2l-F2 and is the same at the base. The set includes a leaf coerced
by I/O, a typed NULL grouped and inserted, and set operations three deep.

## Mutants
A fresh extract of the tip each, four pristine passes, against `bind_names`,
`bind_surface`, `priv_check` and `priv_record`. 26 run: the card's 16, C-2k's
R1b and nine of this gate's own. No worker log was relied on.
- **The card's 16 and R1b: all caught**, each by the tests and rows the card
  names.
- **G1 is UNCAUGHT**, by the whole crate suite too. It skips the check of every
  select item as soon as one key is a reference. It changes 146 of the 5,119
  generated statements, for example `SELECT a = 1 AS a, 1.5 FROM t GROUP BY 2`,
  which then binds. The tip is right, and 17.11 agrees with it. Follow-up
  C-2l-F4.
- **G6 is UNCAUGHT** and changes no answer: the family closure already holds
  the subquery side's equality, as doc §5.1 says. One statement of 12,268
  changes, in function order only. No follow-up.

## Cost
- **By count, at the tip:** depths 2 to 22 with k = 1 and depths 8 and 20 with
  k = 64, each by position, by name and with two keys: nodes are exactly
  `3 * depth + 2k + 2` and entries exactly `depth + 2`. Towers through
  UNION ALL, FROM, DISTINCT, HAVING and a second key are linear too.
- A tower with `ORDER BY 1` at each level still doubles: 7,165 nodes and 2,048
  entries at depth 10. That is C-2i-F6, which the card leaves out.
- **Seconds**, debug, nothing else running:

| Statement | Base | Tip |
|---|---|---|
| tower, depth 16 | 3.60 | 0.03 |
| tower, depth 22 | not run | 0.03 |
| 3,000 items, all grouped by position | 3.22 | 0.16 |
| 400 joins, 400 reads, grouped by position | 0.14 | 0.08 |
| C-2k-F8: keys1000 | 12.36 | 11.96 |
| C-2k-F8: plain1000 | 11.96 | 11.82 |
| C-2k-F8: two400 | 9.80 | 9.73 |

- **C-2k-F8 is unchanged.** Its statements have `Expr` keys. This card only
  removes the comparisons of an item that a key refers to.
- **Closed by this merge:** C-2i-F2 (its GROUP BY half; the ORDER BY half is
  C-2i-F6's), C-2i-F7 and C-2k-F9.

## Trial merge with SQL-RELBUILD-1
A detached worktree on 4c073d42, both branches (72285e04 and this tip) merged
with `--no-commit`.
- Clean: `statement.rs` merges automatically, tree
  `debdbcec88609efdc5b2395d429d349260713dcf`, the same in either order.
- SQL-RELBUILD-1's Acceptance line 3, under `ulimit -v 10485760` and
  `timeout 300`: `ok: nucleus-sql builds in release at opt-level 3 under
  ulimit -v 10485760 and timeout 300`, in 40 s.
- The release test suite under the same cap: rc 0, 15 passed, 0 failed.
- The worktree is removed. The two branches can merge in one pass.

## Rulings
- **ESCALATE 1: the worker's fix is right, and both rows stay.** The longer
  statement is 42803 `"t.a"` on 17.11 (`pg/h1.out` @@0), as at the base and
  here. It does not catch N7. Verdict C-2k's shorter one does, and it is the row
  the first failure under N7 names. The card's Work 2, Mutants row 16 and
  Acceptance line 8 miscopied it.
- **ESCALATE 2: mistaken.** The card's file dates from 05:22:22. 08:05:14 is the
  worktree copy's time, and the two files are byte-identical.
- **Recording order for a coerced leaf that holds a function: accepted.** The
  record now reads `[int8, int4pl, …]` for
  `INSERT INTO t(c) SELECT i + 1 FROM tv GROUP BY 1`, where the base had
  `int4pl` first.
  - The set is equal, so no statement runs that was denied. Only the function
    an error names can change, and only when two are revoked at once.
  - It is §5.1's own order, parent before child, and the order the same
    statement without GROUP BY already had.
  - For the record: 17.11 names `int4pl` when both are revoked (`pg/ord.out`),
    as the base did. Verdict C-2i ruled that no row pins this order.
- **Judgment calls: accepted**, all of them: `group_key`'s lifetime, the
  `map_or_else` for a `None` that cannot occur, and the rest.
- **Anomalies:** `GROUP BY 1` over an aggregate is right (17.11 agrees) and needs
  no row from this card. The stale `same_as` docs are a NIT below. C-2i-F4 is
  unchanged.

## What follows
**C-2m can be cut now**, on the merge of this card. Constraints from this code:
1. A GROUP BY position names a projection, and `shared` holds one binding per
   projection. C-2i-F4 needs positions over output columns, so the number of
   columns a wildcard gives must be known before GROUP BY binds. A key on a
   wildcard's column must become `SelectItem { item: places[p] + offset, .. }`.
2. An ORDER BY key that is a select item takes the same reference. It must keep
   the type as bound, as `GroupKey` does, because an INSERT coerces the item
   later. `for_each_select_root` must not visit it again, and the grouping check
   must skip it only when a GROUP BY key refers to the same item.
3. DISTINCT's test of ORDER BY keeps `Expr::same_as`. A reference passes it.
4. The card carries C-2l-F3 and C-2l-F4, and the capped release build of
   SQL-RELBUILD-1 as an Acceptance line, since it edits this crate's walks.

**C-2k-F7:** take C-2l-F1 with it. Its part (c) cannot reorder
`for_each_select_root`, because the record reads that order: the grouping check
needs a walk of its own, with the select list in list order.

**C-2k-F8:** keep the skip of referred items. Expansions can be kept per key,
because `keys` is fixed for a whole level.

## Follow-ups
- **C-2l-F1 (brought by this card; fails closed; before C-5, with C-2k-F7).**
  Subqueries are compared with the derived `==`, which now tells a reference
  from an expression. `SELECT (SELECT a GROUP BY 1) FROM t GROUP BY (SELECT a GROUP BY a)`,
  the two swapped, the same with `a + 1`, with a name, in HAVING, in ORDER BY,
  and under DISTINCT (42P10) run on 17.11 and at the base and are refused here.
  Compare two levels' keys by their expressions (`group_key`), not by the
  variant. The same comparison has a wider gap that predates the card: range-table
  indexes are the statement's, so a subquery with a FROM never equals its second
  spelling. `SELECT a IN (SELECT z.a FROM u z) FROM t GROUP BY a IN (SELECT z.a FROM u z)`
  runs on 17.11 and is 42803 here.
- **C-2l-F2 (privilege; predates this card; before C-5).** A SELECT DISTINCT's
  equality is read from the output's type after coercion. With EXECUTE on
  `int4eq` revoked, 17.11 denies `INSERT INTO t(c) SELECT DISTINCT i FROM tv`,
  `SELECT DISTINCT i FROM tv UNION SELECT c FROM t`, the same with UNION ALL, and
  `SELECT DISTINCT i FROM tv EXCEPT SELECT n FROM tv` (`pg/dist.out`). Here the
  record holds `int8eq` or `numeric_eq` alone, so each would run. It is D-2's
  fault in another clause: keep the types the DISTINCT was bound with. §5.1's
  sentence needs the same words as C-2i-F8's. It needs `src/priv.rs`, as C-2h-F2
  does.
- **C-2l-F3 (predates this card; in C-2m).** When an output name is ambiguous.
  17.11 takes two select items of one name as one when their expressions are
  equal: `SELECT a AS x, a AS x FROM t GROUP BY x` (and ORDER BY x) runs there and
  is 42702 here. In the other direction, ORDER BY does not see a wildcard's
  names: `SELECT 5 AS a, t.* FROM t ORDER BY a` is 42702 there and here binds and
  sorts by the constant.
- **C-2l-F4 (test row; in C-2m).** G1 above: an ungrouped item beside a referred
  one. Add `SELECT a + 1 AS x, c FROM t GROUP BY 1`, 42803 `"t.c"`, and the two
  items swapped.
- **C-2l-F5 (predates this card; before C-5).** An INTERSECT that binds tighter
  than the operator before it has no parentheses to carry it, and fails:
  `SELECT a FROM t UNION SELECT a FROM u INTERSECT SELECT i FROM tv` is XX000
  `no statement 18446744073709551615 in the query string`. With the parentheses
  written it binds.
- **Note for C-2k-F3:** the reverse case too.
  `SELECT count(*), (SELECT count(u.a) FROM t GROUP BY 1) FROM u` runs on 17.11,
  the aggregate being the outer level's, and is refused here.

## Notes
- NIT: `GroupKey`'s doc says every walk over the statement, the record's
  included, is linear. The record's equality step walks each query's subtree
  again at every level, so it is depth times the statement. It is harmless at
  the parser's depth limit.
- NIT: the module doc of `statement.rs` and the doc of `Expr::same_as` still call
  it the equality of GROUP BY. It is DISTINCT's alone since verdict C-2k.
- NIT: the comment over the five `bind_names` rows can now cite
  `gate-C-2l/pg/h1.out` @@0 for the longer statement.
- Evidence: `~/.cache/nv3-review/gate-C-2l/`.
