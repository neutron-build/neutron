Card: C-2n
Class: core
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: nv3-C-2n-gate-1 (Claude Code session 43a0f561-a9ca-4876-a9f3-db1fa48fb592, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor any commit of the code)
Date: 2026-12-21
Gate-exit: GATE EXIT=0
Commit: 17212633fcdf662009e09289bf2fff980e62b7ba
Mutants: the card's 1 to 30 and the implementer's 31 -> all caught (table below), G03 OWN-KEY-LEAVES-ITEM -> t_unknown_output, G06 WALK-HAVING-BEFORE-WHERE -> t_param_undetermined_node, G07 WALK-LIMIT-BEFORE-OFFSET -> t_param_undetermined_node, G09 WALK-RETURNING-BEFORE-CONFLICT -> t_param_undetermined_node, G12 WALK-ON-CONDITIONS-MISSED -> t_param_undetermined_node, G13 WALK-SET-ARMS-REVERSED -> t_param_undetermined_node, G14 REPEATED-SET-BEFORE-COERCION -> t_param_clause_order, G18 RETURNING-AFTER-SET -> t_param_clause_order, G19 PARENTHESES-RESOLVE -> t_param_clause_order and t_unknown_output, G20 DISTINCT-ARGUMENT-LEFT-UNKNOWN -> t_unknown_output, G21 DISTINCT-TEST-AFTER-TEXT -> t_unknown_output, G22 IN-ARRAYLESS-COMMON-TYPE -> t_priv_check, G25 WALK-CONFLICT-SET-MISSED -> t_param_undetermined_node, G01 JOIN-ON-COLUMN-NOT-OF-LEVEL -> UNCAUGHT, G02 IN-FROM-SUBQUERY-ENTRIES-IGNORED -> UNCAUGHT, G04 LEVEL-AGGREGATE-FLAG-LAST-ITEM-ONLY -> UNCAUGHT, G05 INSERT-OUTPUTS-STAY-UNKNOWN -> UNCAUGHT, G08 WALK-SUBQUERIES-BEFORE-ARGUMENTS -> UNCAUGHT, G10 WALK-FROM-SUBQUERIES-REVERSED -> UNCAUGHT, G11 WALK-JOIN-INPUTS-MISSED -> UNCAUGHT, G15 CASE-THEN-COERCED-FIRST -> UNCAUGHT, G16 ARRAY-CAST-TYPMOD-DROPPED -> UNCAUGHT, G17 NULL-ON-THE-LEFT-DROPPED -> UNCAUGHT, G23 VALUES-COLUMN-TYPES-FIRST -> UNCAUGHT, G24 IN-FIRST-USE-DETERMINED -> UNCAUGHT
Followups: C-2n-F6, C-2n-F7, C-2n-F8

## Summary
**REWORK, for one defect: an OFFSET written over a parenthesized query is bound
after the LIMIT inside the parentheses.** It breaks the card's must-hold: 17.11
and the base bind the statement and the tip refuses it. Everything else judged
holds: 110,000 generated statements of this gate, 3,069 of clause order and some
270 by hand found no second defect of the card. The rework is small.

Evidence: `~/.cache/nv3-review/gate-C-2n/` (`fz/*.cmp` base, tip and 17.11
compared; `mut.*.log`; `surv.out`, `surv2.out`; `pg/out/`; `fresh.out`).

## The defect
`(SELECT 1 FROM t LIMIT (SELECT count(*) FROM u WHERE $1 IS NULL)) OFFSET $1`
- 17.11: binds, `$1` bigint. Base: the same. Tip: 42P08 `could not determine
  data type of parameter $1`.
- The same through double parentheses, over a set operation or a VALUES list in
  the parentheses, in a FROM subquery, in an IN subquery, and as an INSERT's source.
- Of the same order: `(... LIMIT (... a = $1)) OFFSET $1` gives `$1` integer where
  17.11 gives bigint (the base too); `(SELECT 1 FROM t LIMIT zz) OFFSET yy` names
  `zz` where 17.11 names `yy`; and `(... LIMIT (... $1 = 1::int8)) OFFSET (... $1
  IS NULL)` binds where 17.11 is 42P08 (the base too).

**Cause.** PG's `insertSelectOptions` puts the clauses written over the
parentheses into the one SELECT, which then binds OFFSET before LIMIT.
`bind_query_inner` (`src/bind/query.rs:421`) pushes only ORDER BY down. An OFFSET
of the outer query is bound after the body has come back, inner LIMIT included.
D-4's order holds without parentheses, and with the OFFSET inside and the LIMIT outside.

**Required.**
1. Bind the OFFSET written over the parentheses before the LIMIT or FETCH written
   inside them, at any depth, where the ORDER BY is pushed to. The tree and the
   place of the bound clauses may stay as they are.
2. Rows on 17.11's answers: the statement above, its INSERT and set-operation
   forms, the `a = $1` form, the `zz`/`yy` form and the wrong accept.
3. The rows for the surviving mutants, below. Each is logic this card wrote.

## 1. The must-hold
Own seeds and generator (`geng.py`; m1 90317, m2 4410, m3 77123).

| set | statements | 17.11 binds | base equal | tip equal |
|---|---|---|---|---|
| m1 | 30,000 | 13,851 | 11,372 | 13,231 |
| m2 | 40,000 | 18,269 | 15,435 | 17,928 |
| m3 | 40,000 | 18,506 | 15,656 | 18,195 |

- The base equals 17.11 and the tip binds with other types: 0 in every set.
- 17.11 and the base bind and the tip refuses: the defect (it is found by
  `order.py`, 40 shapes, every pair of slots), and **six** generated statements
  that are no defect. In all six the base bound only by giving a parameter another
  type than 17.11 does. The right type now meets an older refusal: three are `||`
  with an operand that is not text (spec §8, O-3), two are `ARRAY[...]::T[]` with a
  typed parameter (C-2n-F1), one is an INSERT from a set operation (C-2n-F7).

**Ruling on the card's words.** The must-hold reads, corrected: *no statement that
17.11 binds, and the base binds with 17.11's types, is refused at the tip or bound
with other types; one the base bound with other types may be refused where a
refusal older than the card stands in the way.*

## 2. New wrong accepts
31 in 110,000 (3, 14, 14), and 3 by hand.
- All but one: an outer level's aggregate inside a subquery that 17.11 refuses for
  the outer clause, 42803, as `SELECT 1 FROM t WHERE (SELECT max(t.a) FROM u GROUP
  BY 1) = 1`. This is **C-2k-F3**, older than the card and **widened by it**: the
  base refused these by accident, for GROUP BY or for a parameter. The queue row
  covers the kind.
- One: 22P02, the text `'7'` as an array literal through a set operation. Two of
  its kind bind at the base too. No row names it; it belongs with C-2n-F1.

## 3. One type for each Param, and the record
- Violations at the tip: 0 in every set (every Param node has the reported type;
  every function, column and lock in the bound statement's Debug text is in the
  record). At the base: 961, 1,375, 1,388.
- Relation sets of the statements bound at both (12,221, 16,632, 16,891): 0 differ.
- One function revoked at a time on 17.11: 1,793 statements, 5,776 denials. **No
  function lost against the base.** Two denials the tip's record lacks, both
  `ARRAY[..., $n]::int4[]` or `::int8[]`: 17.11 casts each element straight to T
  (`int4(int8)`, `int8(int4)`), this binder through the common type. One is a hole
  at the base too, the other was refused there. So **C-2n-F1 is a privilege gap as
  well and must close before C-5.**
- What the record holds and 17.11 does not check is negators and folded or dead
  calls (O-8). `UPDATE t SET a = (SELECT ... u) WHERE a IN (SELECT ... tv)`: the
  same relations at base and tip.
- **The ruled row of priv_record.rs is right:** `c IN (1, ..., 9)` is denied for
  `int8eq`, `hashint8` and `int8(int4)`, and runs with `int84eq` revoked
  (`C-2n-probes2/out/d2.out`).

## 4. The deviations and slips
- **Repeated SET column after coercing: right.** 17.11 finds it in its rewriter,
  after the analysis. Its code and text (42601 `multiple assignments to same column
  "a"`) differ here (42701), as at the base.
- **CASE coerced ELSE first: right, measured.** `CASE WHEN a = 1 THEN 'abc' WHEN a =
  2 THEN 5 ELSE 'xyz' END` names `xyz` on 17.11 and at the tip, simple CASE too. No
  row holds it (G15).
- **Array typmod:** the types agree with 17.11; no row holds the typmod (G16).
- **D-2's walk,** a row per pair of clauses: all agree but the defect and `INSERT
  INTO t(b) (VALUES (...)) RETURNING ...`, where a parenthesized VALUES of one row is
  a plain VALUES to 17.11 and the other parameter is named (C-2n-F7). The DETAIL of a
  set operation can name its types in the other order: the card's Trap, confirmed,
  no defect.
- NIT: comments outside Limit 9 are edited; each edit is true of the new order.
- NIT: three comments are stale. `statement.rs:759` (`OrderKey`: "or by GROUP BY"),
  `statement.rs:1246` (`for_each_select_root`: "at the group key's place, where the
  binder bound it") and `expr.rs:1655` (`figure_colname`: "GROUP BY names
  the select list before it is bound"). Take them in the rework.

## 5. GROUP BY without the pre-binding
Positions (zero, negative, too large, fractional), wildcards, ambiguous names and
aggregates of outer levels agree with 17.11, but for C-2k-F3 and C-2l-F3. Cost, debug
build: node counts equal and linear; 1,600 items grouped by name 777 ms at the base,
171 ms at the tip; IN lists of 4,000 elements 209 to 225 ms; 800 `$n` items ordered by
themselves 10 to 29 ms, a small square bounded by the 1,664 items.

## Mutants
Fresh extracts, the whole crate suite each; a pristine pass before and after, 28 of
28. The card's 30 and no. 31: **31 of 31 caught** (`mut.*.log`). This gate's 25: 13
caught, **12 survive**. None is equivalent: each has a statement whose answer it
changes, and the tip gives 17.11's (G16: the record; G05: the bound outputs).
The rows below but G05, G08 and G16 were run together on 17.11 and the tip (`fz/h6.cmp`);
G08 is in `fz/h1.cmp`'s set.

| mutant | a row that catches it |
|---|---|
| G01 | `SELECT 1 FROM t JOIN u ON $1 IN (t.a, u.a, 2.5)`: 42P08, integer versus numeric |
| G02 | `SELECT $1 IN ((SELECT x FROM (SELECT t.a AS x) q), 1::int8) FROM t`: 42P08, integer versus bigint |
| G04 | `SELECT (SELECT max(t.a) FROM u), t.b FROM t`: 42803 for `t.b` |
| G05 | the outputs of `INSERT INTO t(a) (SELECT $1)`: integer, not unknown |
| G08 | `SELECT 1 FROM t WHERE ($2 IS NULL) IN (SELECT $1 IS NULL) AND a = $1 AND a = $2`: `$2` |
| G10 | `SELECT 1 FROM (SELECT $2 IS NULL AS x) p, (SELECT $1 IS NULL AS y) q WHERE 1 = $1 AND 1 = $2`: `$2` |
| G11 | `SELECT ($1 = 1::int8) FROM (SELECT true AS x) s JOIN (SELECT $1 IS NULL AS y) r ON true`: 42P08 |
| G15 | the CASE of section 4 |
| G16 | the record of `SELECT ARRAY[$1, 'abcd']::varchar(2)[]` holds `varchar` (669) |
| G17 | `SELECT NULL IS DISTINCT FROM $1, $1 = a FROM t`: 42P08 |
| G23 | `VALUES ($1, $2), ($2, $1), (1::int8, 'a'::text)`: `$2`, bigint versus text |
| G24 | `SELECT $1 IN ($1 + 1, 2.5)`: 42P08, integer versus numeric |

## Follow-ups
- **C-2n-F6 (P, predates the card, before C-5).** A plain statement panics the
  binder: `SELECT v >= 'a' FROM tv` (also `<=` and BETWEEN; a varchar column against
  an unknown on the right). Index out of bounds at `src/bind/resolve.rs:209`:
  `selected` has an entry for each unknown argument and is read by argument position.
- **C-2n-F7 (P, predates the card, not before C-5: it fails closed).** An INSERT whose
  source is a set operation takes no assignment cast (bigint or numeric to integer),
  and `INSERT INTO t(a) (VALUES ('1'))` is 42804; 17.11 runs both.
- **C-2n-F8 (small, predates the card, not before C-5).** `SELECT DISTINCT $1 FROM t
  WHERE b = $1 GROUP BY 1 ORDER BY $1` binds; 17.11 is 42P10, since GROUP BY has made
  the item text when DISTINCT is tested.
- Changed rows: **C-2n-F1** to before C-5 (section 3); **C-2k-F3** is widened (section 2).

## The gate run
`fresh-gate.sh` from the scaffold, commit 17212633fcdf662009e09289bf2fff980e62b7ba, base
834a96f49b9d5f2f1c3e3bef7e34d3694a42687c, 5,208 files hashed: 1,378 tests passed, 0
failed, 1 ignored, last line `GATE EXIT=0`. No known load row failed. `enforcement-tests`
was skipped by the script (no scripts/ or tools/ change). Acceptance lines 1 to 11 run
again on the tip: all ok. Scope: 11 files, all in Touch only; no added `unsafe`,
`unwrap`, `expect` or `panic!` in src.
