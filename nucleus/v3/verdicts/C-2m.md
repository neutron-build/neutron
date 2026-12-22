Card: C-2m
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: nv3-C-2m-regate-2 (Claude Code session f528b26d-5321-458e-ae31-00b2bed2d721, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card, nor any commit of the code, nor the two earlier verdicts, which were nv3-C-2m-gate-1's, session 744d7216-118d-4d62-be78-9cd6f6f7777a, and nv3-C-2m-regate-1's, session 180ee985-67c2-4c54-9a05-cb3222eef005)
Date: 2026-12-21
Gate-exit: GATE EXIT=0
Commit: 39238b34dc31e585cf67574f5aaee9256d59710f
Mutants: 1 ORDER-KEY-REBOUND -> t_bind_names and t_order_reference and t_bind_cost_keys, 2 ORDER-KEY-ITEM-VISITED-TWICE -> t_bind_names and t_order_reference and t_bind_cost_keys, 3 ORDER-KEY-PLACE-IS-PROJECTION -> t_order_reference, 4 ORDER-POSITION-COUNTS-PROJECTIONS -> t_order_positions and t_order_reference, 5 GROUP-POSITION-COUNTS-PROJECTIONS -> t_order_positions and t_order_reference, 6 WILDCARD-COLUMN-KEY-REBOUND -> t_order_reference, 7 DISTINCT-REFERENCE-REFUSED -> t_order_positions and t_bind_names, 8 OPERAND-REBOUND-BETWEEN -> t_operand_once and t_bind_cost_keys, 9 OPERAND-REBOUND-IN -> t_operand_once and t_bind_cost_keys, 10 OPERAND-REBOUND-CASE -> t_operand_once and t_bind_cost_keys, 11 OPERAND-CLONED-NOT-REFERRED -> t_operand_once and t_bind_cost_keys, 12 OPERAND-LEAF-REFERRED -> t_operand_once, 13 OPERAND-NOT-READ-IN-EQUALITY -> t_operand_once, 14 OPERAND-READ-WITHOUT-ITS-COERCION -> t_operand_once, 15 OPERAND-EQUALS-ANYTHING -> t_operand_once, 16 PARAM-NUMBER-UNBOUNDED -> t_param_number, 17 PARAM-ZERO-AS-BEFORE -> t_param_number, 18 PARAM-GAP-NOT-UNDETERMINED -> t_param_number and t_bind_types, 19 GIVEN-TYPE-ZERO-DROPPED -> t_param_number, 20 TARGET-LIST-LIMIT-DROPPED -> t_target_list_limit, 21 TARGET-LIST-LIMIT-OFF-BY-ONE -> t_target_list_limit, 22 TARGET-LIST-KEYS-NOT-COUNTED -> t_target_list_limit, 23 TARGET-LIST-KEYS-COUNTED-TWICE -> t_target_list_limit, 24 TARGET-LIST-CHECKED-LAST -> t_target_list_limit, 25 TARGET-LIST-CHECKED-EARLY -> t_target_list_limit, 26 TARGET-LIST-ARM-LATE -> t_target_list_limit, VECTOR-SIZED-BY-NUMBER -> t_param_number, G01 NESTED-HOLDER-NOT-TAKEN-SAME_AS -> UNCAUGHT, G02 CASE-OPERAND-READ-AS-COMPARISON -> UNCAUGHT, G04 GROUP-PLACE-IS-FIRST-OF-WILDCARD -> t_order_positions and t_order_reference, G05 ORDER-KEY-TYPE-WRONG -> t_bind_names and t_order_reference, G06 UNDETERMINED-NAMES-FOUND -> t_param_number and t_bind_types, G07 ATOI-WRAPS -> UNCAUGHT, G08 SELECT-ORDER-EXPR-NOT-A-ROOT -> UNCAUGHT, G08b QUERY-ORDER-EXPR-NOT-IN-RECORD -> t_priv_check and t_priv_record, G09 GROUP-KEYS-NOT-COUNTED -> t_target_list_limit, G10 VALUES-NOT-LIMITED -> t_target_list_limit, G12 CASE-HEAD-NOT-DETERMINED -> t_operand_once, G13 GROUPED-LATER-USE-NO-HOLDER -> t_operand_once, G14 DISTINCT-NOT-TESTED -> t_bind_names and t_operand_once, G15 IN-PARAM-NOT-DETERMINED -> t_operand_once, G16 POSITION-PAST-LAST -> t_bind_names, G18 CHECK-HOLDER-NOT-UPDATED -> UNCAUGHT, G18b GROUPED-HOLDER-NOT-UPDATED -> UNCAUGHT, G19 PARENTHESES-KEYS-LOST -> t_target_list_limit, G20 CASE-NOT-A-HOLDER -> UNCAUGHT, G21 LATER-USE-TYPE-IGNORED-IN-CHECK -> t_operand_once
Followups: C-2m-F4, C-2m-F5, C-2m-F6, C-2m-F7, C-2m-F8, C-2m-F9, C-2m-F10

## Summary
*Clerical:* the code judged, and the commit the fresh gate ran on, is
4dcdf51f58098c24e047f65170abbe413f8df4c1; the `Commit:` line names 39238b34, which
differs from it in this verdict file alone, because `merge-card.sh` requires the
verdict commit's immediate parent there and three verdict commits stand on the
code, so this commit corrects that line and changes no finding.

**Third verdict on this commit: MERGE-WITH-FOLLOWUPS. The code never changed;
the card's decision D-8 did, twice.**
1. **49644f50, nv3-C-2m-gate-1: ESCALATE.** No defect in the code. The ruling on E1
   (only a repeated record entry may go) was false for a simple CASE, whose
   discarded binding at the base repeats nothing. D-8 was amended.
2. **6e821f60, nv3-C-2m-regate-1: ESCALATE.** Again no defect the card brought. The
   amendment (denied stays denied, functions equal in order everywhere) was
   false when a parameter in the operand changes its type. D-8 got its third text.
3. **This gate, nv3-C-2m-regate-2.** What decides the merge holds: the record has
   every function and relation of the tip's bound statement, and no relation
   denial is gained or lost. **One sentence of the third text is still false as
   worded, and one is incomplete.** Neither is an ESCALATE: each difference they
   miss is ordered by the card's own D-1 and D-2, or falls under the bullet on
   parameters that change type, and none is a wrong answer the card brought
   outside C-2m-F8.

## This gate, 1: the third text of D-8, sentence by sentence
Evidence: `~/.cache/nv3-review/regate2-C-2m/`. New: 24,000 statements with
parameters below operators in operands, WHENs, list elements and ORDER BY items
(`fuzz/gen3.py`), bound at base and tip, each record checked for 47 role set-ups.
The first gate's 30,000 were compared again from its saved output.

| Bullet | Ruling |
|---|---|
| Relations | **True.** Every lost entry is contained in a kept one; no relation denial gained or lost; another name only in statements with a CASE |
| Functions and outcomes | Functions: **true** where no parameter has two types (no difference in 22,745 such statements that bind at both). Outcomes: **false as worded** |
| A parameter changes its type | **True, incomplete** |
| The record holds what the statement uses | **True of everything this card touches**; one older gap, C-2l-F2 |

**Outcomes.** "Binding the operand or the item once changes no outcome, for every
statement in which no parameter changes its type after that first binding":
- `SELECT (SELECT count(*) FROM u) + a AS z, count(*) FROM t GROUP BY 1 ORDER BY z`
  has no parameter. The base refuses it, 42803; the tip and 17.11 bind it. The
  base's second binding made a second subquery, unequal to the group key. D-2
  orders this. Of 51 such statements 17.11 binds 46; the other 5 bind at the
  base once the ORDER BY is taken off, so they are older faults: four are
  C-2m-F10, and one is a CASE operand bound after its WHEN values (C-2m-F8).
- In four of the five known statements, `$1 = (a + $1 > 0)`, the type changes
  **during** the first binding, not after it. The next bullet covers them.
- True words: *"for every statement in which no parameter is given two types,
  but that an ORDER BY reference to a grouped item that holds a subquery now
  binds, as on 17.11."*

**A parameter changes its type.**
- A check may also **gain** a function: `CASE (a + $1) WHEN $1 THEN 1 WHEN c THEN 2 END`
  records `int48pl` at the base and `int4pl` at the tip. The tip's tree calls
  `int4pl`, and so does 17.11: it denies the statement with `int4pl` revoked and
  runs it with `int48pl` revoked (`pg/out/k.out`).
- **The five are examples, not the extent.** Counting them, 110 statements with a
  parameter of two types, refused at the base for another reason than a
  wildcard position, bind at the tip: 17.11 refuses 85 and binds 25, for example
  `SELECT CASE (a - $1) WHEN a THEN $1 END AS x FROM t ORDER BY x`, where it makes
  `$1` integer and the tip text. All are C-2m-F8.
- No statement that the base binds is refused at the tip.
- "The fault and its cure are one place" is not exact: the cure is in `coerce.rs`
  and in the order of `bind_case` (C-2m-F8's second point).

**The record.** Two checks of each of 24,218 bound statements (the earlier gates'
and the new ones; 502 with a parameter of two types), `tests/zz_rec.rs` of the
evidence tree:
- **No walk of the crate's:** the bound statement's Debug text, privileges left out,
  searched for every function id, column reference and row lock. Each is in the
  record, and each relation of the range table has its entry. 283,409 function
  and 134,336 column references; **no violation**. With one function struck from
  the record, all 23,878 records tried were reported.
- **The statement written out:** each `Operand` and each ORDER BY reference
  replaced by a real copy, and the record made again. The same functions and
  the same relation entries in every statement.
- **By reading.** `record` is made from the finished statement, never from what
  the binder did. `Operand` is a leaf; its first use is a real node under the
  same construct, which the walk visits. Rules h to k read an operand's type,
  which an `Operand` carries, and the columns of list elements and of `=`
  comparisons, where an `Operand` never stands without its holder.
- **The older gap.** Both checks take the record's own rule for DISTINCT, so
  neither can see C-2l-F2: `INSERT INTO t(c) SELECT DISTINCT i FROM tv` records
  `int8eq` and not `int4eq`. Base and tip record the same, no node of the
  statement names the function, and the card does not touch the rule. Not a
  REJECT of this card.

## This gate, 2: merge now, and C-2m-F8 next
**Yes.** The number five was not the reason to accept; these are:
- The fault is the base's. `SELECT $1 = (a + $1 > 0) FROM t` binds there with the
  same unsound tree. The base refused some statements by an accident of binding
  twice. C-2m-F8's two rules, a parameter keeps its first type and a CASE's
  operand binds first, are what 17.11 does, and settle the whole class.
- No record is short because of it, so nothing passes a check it should fail.
- No crate depends on nucleus-sql, so no wrong accept reaches a caller.
- Waiting has a cost: the base panics on `$9223372036854775807`, reads a wrong
  column past 65,535, sorts by a wrong column, and grows exponentially.
- Folding F8 in would need `coerce.rs`, F5's rows and a new measurement: a card,
  not a repair of this one.

**What this rests on.** QUEUE's row C-2m-F8 says it is the crate's next card and
that C-5 depends on it, but QUEUE has no row C-5 to carry that. When C-5 is cut,
its Depends must name C-2m-F8, F5 and F10. F8's rows need the shapes above:
the change during the first binding, a gained function, and a THEN result
that is the parameter.

## This gate, 3: the saved gate run
Confirmed: `gate.out` names commit 4dcdf51f58098c24e047f65170abbe413f8df4c1 and base
60ee5dedafe345ca42f328fb556f2e379bde99c2, every STEP reads EXIT=0 but the skipped
enforcement tests, the last line is `GATE EXIT=0`, `gate.rc` is `rc=0`, and
`nucleus/v3-scaffold` is still 60ee5ded. Relied on, not run again. The branch adds
only this file to the gated commit.

**Not run by this gate:** the fresh gate, any mutant, the cost towers, the
acceptance lines, a release build.

# The second gate's findings (nv3-C-2m-regate-1)
It ruled on D-8's second text. Its proposed words for D-8 became, in substance,
the third text's first three bullets.

## Re-gate 1: what refuted the second text
`SELECT CASE (a + $1) WHEN 1.5 THEN 1 WHEN $1 THEN 2 END FROM t`: the base records
`numeric_add` and `int4pl`, the tip `int4pl`, which is what 17.11 calls. With
`numeric_add` revoked the base denies it; the tip and 17.11 do not.
- **Cause.** The WHEN values are bound before the operand, so the `$1` of the WHEN
  is still unknown when `a + $1` makes the parameter int4. Coercing it then makes
  the parameter numeric (`coerce.rs:180-185`), and the base bound the operand
  again after that.
- **Denied at the base, allowed at the tip:** four (statement, role) pairs over
  three statements (`WHEN 1.5`, `WHEN c`, `abs(a + $1) WHEN 1.5`), by
  `numeric_add`, `int48pl` and `abs(numeric)`.
- **Order alone** differs with `(SELECT count(*) FROM u WHERE a = $1)` as the
  operand and `$1` as a WHEN.
- **Five statements refused at the base bind at the tip:** `$1 = (a + $1 > 0)` as
  the operand of a BETWEEN, of an IN list and of a CASE, and as an item under
  `ORDER BY 1` (17.11: 42P08), and `CASE a = $1 WHEN $1 THEN 1 END` (17.11: 42883).
- **Why the first gate missed it.** Its generator wrote no parameter below an
  operator in the operand.
- The discarded entries' SELECT sets are not always empty: an operand's subquery
  with a USING or NATURAL join, or with a FROM subquery, leaves columns there.

### What does hold, for relations
- **Argument.** The base's bindings of the operand stand side by side in the range
  table: `bind_case` binds the WHENs, results and ELSE before the first, and
  coercions add no entry. Each binding has the same relations in the same order.
  What the record takes from the discarded one (rule a, rule c, a FROM
  subquery's columns and locks) it takes from each kept one too, so every
  discarded set is contained in the kept entry's. If the discarded entry is
  denied, the kept one is. So no relation denial is gained or lost, and the name
  moves only between relations of the operand.
- **Tried.** 59 statements by 44 role set-ups (every mix of no, one-column,
  other-column and whole SELECT on `u` and `tv`, with and without UPDATE; four
  with functions revoked): relations read with no column, joins, USING, FROM subqueries and
  locks inside them, FOR UPDATE, correlated and nested subqueries, CASE in CASE,
  set operations, EXISTS, IN, DML, ON CONFLICT, CHECK constraints. 52 bind at both,
  7 fail alike. Each tip record is the base's with entries left out, in order;
  no lost entry is without a kept one that implies it; **no relation denial is
  gained or lost**; 30 checks name another relation.
- **Whole-row references** are 42703 and `u.*` in a call is 0A000, at both. **Views**
  are outside the slice (§4, `catalog.rs`) and were not tried.

## Re-gate 2: the 75 denials where 17.11 names the base's relation
All 408 were re-read from `pg/den2.json` and `pg/out/den2.out`: 333 and 75, as the
first gate says.
- **They are one shape.** In all 75 the operand holds
  `(SELECT CASE (SELECT i FROM tv LIMIT 1) WHEN u.a THEN 1 END FROM u LIMIT 1)`, a
  subquery on `tv` inside the select list of a subquery on `u`, and the role
  has SELECT on `u (d)` alone.
- **It is an older ordering difference, hidden by accident.** 17.11 checks a
  nested sub-select that it does not pull up before the one it is written in; this
  crate checks in range-table order, outer first. No CASE is needed:
  `SELECT (SELECT (SELECT i FROM tv LIMIT 1) + u.a FROM u LIMIT 1) FROM t` names
  `tv` there and `u` here, at the base and at the tip. (The reason, that the
  planner lists the inner subplan first, is this gate's reading; the order is
  observed.)
- **Why the base agreed.** The discarded `u {}` passed on `u (d)`, so the
  discarded `tv {}` was the first to fail. For a role with nothing on `u` the
  base names `u` and 17.11 `tv`, for the same statement.
- So the card brought no wrong order. The order across subqueries is not in the
  doc; verdict C-2b's T-3 observed one FROM list only. C-2m-F9.

## Re-gate 3: the follow-ups F4 to F7
- **F4 and F5 hold.** Checked in the saved output and run again on 17.11
  (`pg/out/f.out`): F4's `abs(a) = a`, `NOT IN` and `AND c = 3` cases; F5's `$1`, `'7'`
  and NULL operands, `$1 IN (1, 2.5)` as numeric, and `$1 IN ('3', 1, c)`. Base and
  tip answer each alike, so both predate the card. The four rows they name do
  pin the wrong answer.
- **F6's G18 statement** is 42803 `"t.a"` on 17.11 and here.
- **Tiers and the before-C-5 marks are right.** F4 and F5 change what binds, P and
  before C-5. F6 is tests only, so a P card may take the S gate; its rows guard
  what C-5 reads. F7 is a missing repeat of a WARNING, S, not before C-5.
- **F6's last row** (the record of a CASE over a subquery) must follow the corrected
  D-8. It should have a USING join in the operand.

## Re-gate 4: the saved gate run
`gate.out` names commit 4dcdf51f58098c24e047f65170abbe413f8df4c1 and base
60ee5dedafe345ca42f328fb556f2e379bde99c2, every STEP reads EXIT=0 but
`enforcement-tests SKIPPED (no scripts/ or tools/ change)`, the last line is
`GATE EXIT=0`, `gate.rc` is `rc=0`, and `nucleus/v3-scaffold` is still 60ee5ded. It
was relied on and not run again.

**Not run by the re-gate:** the fresh gate, any mutant, the 24,000 statements, the
cost towers, the acceptance lines.

# The first gate's findings (nv3-C-2m-gate-1)

## Point 1: the rest of E1 is proved
Every statement was bound at the base and at the tip: 24,000 general ones, 1,500
for each of ORDER BY, BETWEEN, IN and CASE with subqueries.
- **ORDER BY (by position, by name, DISTINCT, beside a wildcard), BETWEEN and
  IN:** with the repeats dropped, entries and order are equal in every statement
  that holds no CASE, and the first denial is equal in every one.
- **Functions:** equal, in order, in every statement, CASE included. *Re-gate: true
  of those statements, not in general; see Re-gate 1.*
- **Nothing reads the repeated entry.** `priv.rs` finds an entry by its own
  range-table index. `check` asks each entry alone, in order, so a repeat can
  only ask what was granted already. Rule j pushes a relation's functions once
  by id. The type closure is a set.

## Point 2: the deviations are right
- **The check in `bind_query`.** Its callers are the statement's query, an
  INSERT's source, a FROM subquery and an expression's subquery. The leaves of a
  set operation are checked in `bind_set_expr`, each before the next. A body in
  parentheses is read through. So each body is checked once and none is missed.
  This gate's further statements on the limit (INSERT's VALUES, DISTINCT, locks,
  parentheses, UPDATE and DELETE sources, joins, arms in arms) all answer as
  17.11 does, except WITH, which is 0A000 here as at the base.
- **The two walks in `priv.rs`** skip a reference, which was visited as its item.
  Mutant G08b shows an expression key still counts.
- **The parameter's type** is re-read as a second binding read it. For BETWEEN
  that is 17.11's answer; for IN and CASE see C-2m-F5.
- **The grouping check.** 24,000 generated statements, about four in ten of them
  built around a construct, its written-out form and its parts as keys, against
  17.11: **none
  that the base answered as 17.11 does is answered otherwise at the tip**, and
  605 that the base got wrong are right now. The wrong accepts and refusals that
  remain are the base's too (C-2m-F3, F4, F5, and older rows). *Re-gate: five
  statements outside that set are new wrong accepts; see Re-gate 1.*
- **The wildcard's fault** keeps its order: 17.11 names `zz` for
  `SELECT zz, q.* FROM t` and `q` for the two swapped.

## Point 3: the NOTICE raised once
The claim is true, and mostly an improvement. For `now()::timestamp(7)`:

| Where the operand stands | 17.11 | Base | Tip |
|---|---|---|---|
| IN list, simple CASE, ORDER BY 1 or by name | once | once per binding | once |
| BETWEEN | **twice** | twice | once |

17.11 transforms a BETWEEN's operand twice, so its WARNING on a type modifier
comes twice. An identifier's truncation comes from the lexer, once per
identifier written, and there the tip is right. No outcome, type or record
changes. C-2m-F7.

## Point 4: `Head::Operand` always finds its operand
A probe with a reader of its own resolved every `Operand` by the doc's rule,
put the operand in its place, and compared the whole statement with the base's,
where each use is a real copy. In all of the statements above that bind, nested
constructs, coercions, typmods, arrays, aggregates and subqueries included:
- none was without a holder, of another type or level, or a leaf referred to;
- the trees are equal but for the wildcard positions this card corrects, the
  type of an unknown constant's key (now the item's text), the repeated FROM
  subqueries, and one undetermined parameter below `IS NULL`.

A comparison never stands between two holders: the first use and every later one
are under the construct's own node, and `boolean_chain` only appends to it.

Two rules for C-5, which the doc implies but does not say:
1. The holder is found from the tree. **Resolve each `Operand` before a WHERE is
   split into its AND-terms, or a subexpression is replaced by a group key.**
2. When a group key cuts off the first comparison, the operand is still read
   through it.

## Gate run
- `fresh-gate.sh` from a `--no-local` shallow clone of scaffold
  `60ee5dedafe345ca42f328fb556f2e379bde99c2`, CPUWeight 10000,
  `CARGO_BUILD_JOBS=4`:
  - `fresh-gate: commit 4dcdf51f58098c24e047f65170abbe413f8df4c1`
  - `fresh-gate: base 60ee5dedafe345ca42f328fb556f2e379bde99c2`
  - `fresh-gate: checks passed (5207 files hashed in 1.81 s)`
  - `fresh-gate: 2 file(s) matched through their eol conversion`
  - every STEP `EXIT=0`, `relbuild` (the capped release build) included;
    `enforcement-tests SKIPPED (no scripts/ or tools/ change)`; 1371 tests
    passed, 0 failed, 1 ignored; last line `GATE EXIT=0`, rc 0.
- This gate's small debug builds of nucleus-sql ran beside the fresh gate. No
  other release build was made.
- **Scope: ok.** Twelve files, all in Touch only. No `unsafe`, `unwrap`,
  `expect` or panic macro is added under `src/`. The only test lines removed are
  those of Work 2's table. Acceptance lines 6, 9, 10 and 11 were re-run and pass. Lines 1
  to 5, 7 and 8 were not re-run one by one: the fresh gate runs the whole test
  suite, and the implementer ran them. No timing was taken in the release
  profile.

## Mutants
A fresh extract each, a pristine pass before and after, against the four changed
test binaries, `priv_check` and `priv_record`.
- **The card's 26 are all caught**, by the tests the card names. So are the
  implementer's nine (13a, 13b, 27 to 33). VECTOR-SIZED-BY-NUMBER ran under
  `ulimit -v 6291456` and aborted on an allocation of 8,589,934,588 bytes.
- **Own: 20 run, 13 caught, 7 not.**
  - G01, G02, G07, G18 and G18b change answers the tip has right: missing rows,
    C-2m-F6.
  - G08 and G20 change nothing in 25,500 statements. G08's walk reads a list
    `bind_query_inner` has emptied by then, as at the base.

## Cost
- Towers of BETWEEN, IN, CASE and the three mixed, depth 12 and 18, grouped by
  themselves, by another tower, under DISTINCT and ORDER BY: at most 438 nodes
  and 26 ms each, debug.

## Follow-ups
- **C-2m-F4 (P; predates this card; before C-5, with C-2m-F3).** Which
  expressions a construct equals. On 17.11:
  - a simple CASE's comparison is over a placeholder and equals no written `=`:
    `SELECT CASE abs(a) WHEN a THEN 1 END FROM t GROUP BY abs(a), abs(a) = a` is
    42803 there and binds here;
  - `NOT IN` is an AND of `<>`, not a NOT over an OR;
  - a BETWEEN is never merged into the AND beside it:
    `SELECT (abs(a) BETWEEN 1 AND 2) AND c = 3 FROM t GROUP BY abs(a) BETWEEN 1 AND 2, c`
    runs there and is refused here, and grouped by the three terms written out it
    is 42803 there and binds here.

  Two UNMEASURED rows of `t_operand_once` pin the wrong answer and must change:
  the one with `AND c = 3` and the one with `NOT IN (a, c)`. Both are 42803
  `"t.a"` (`pg/out/rows.out`, `h1.out`, `cs.out`).
- **C-2m-F5 (P; predates this card; before C-5).** The type of an unknown
  operand.
  - 17.11 makes a simple CASE's unknown operand text before it looks at the WHEN
    values: `SELECT CASE $1 WHEN 1 THEN 2 WHEN 2.5 THEN 3 END` is 42883
    `operator does not exist: text = integer`, and so with `'7'` or NULL. Here it
    binds.
  - It gives an IN list's non-column elements one common type first:
    `$1 IN (1, 2.5)` makes `$1` numeric; here it is integer, so a client's 2.5
    is refused. `$1 IN ('3', 1, c)` runs there and is 42883 here.

  Two UNMEASURED rows pin the wrong answer and must change: `$1 IN (1, 2.5)`
  with `[23]`, and the CASE above with `[1700]` (`pg/out/h1.out`, `h2.out`).
- **C-2m-F6 (tests only, a P card that may take the S gate; brought by this
  card; before C-5).** Rows for the uncaught mutants, each run on 17.11
  (`pg/out/wit.out`):
  - G02: `SELECT CASE abs(a) WHEN 1 THEN 2 END FROM t GROUP BY abs(a)` binds;
  - G01: `SELECT DISTINCT b = 'x' AND (abs(c) BETWEEN 1 AND 2) FROM t ORDER BY b = 'x' AND (abs(c) >= 1 AND abs(c) <= 2)`
    binds;
  - G18b: `SELECT b = 'x' AND (abs(c) BETWEEN 1 AND 2) FROM t GROUP BY b = 'x' AND (abs(c) >= 1 AND abs(c) <= 2)`
    binds;
  - G18: `SELECT ((a::int8) IN (a, c)) AND c = 3 FROM t GROUP BY ((a::int8) = a), (c)`
    is 42803 `"t.a"`;
  - G07: `SELECT $18446744073709551617::int4` is 42P02 `$-1`;
  - the record of a CASE whose operand holds a subquery, one with a USING join
    among them, as D-8 is corrected (Re-gate 1).
- **C-2m-F7 (S; brought by this card; need not close before C-5).** A BETWEEN's
  operand with a type modifier past the limit gives its WARNING twice on 17.11
  and once here.

- **C-2m-F8 (P; predates this card, which widens it; before C-5, with C-2m-F5).**
  A parameter keeps its first type. `coerce.rs:180-185` overwrites it, against
  §3.3 ("the first type it is coerced to; one parameter has one type in a
  statement"), so a bound statement reads one parameter with two types.
  - 17.11 refuses the second type: 42P08 `inconsistent types deduced for parameter
    $1`, DETAIL `integer versus numeric` in `$1 IN (a, 2.5)`, which binds here. So
    does `SELECT $1 = (a + $1 > 0) FROM t`.
  - A simple CASE's operand must then be bound before its WHEN values, as 17.11
    does: `CASE (a + $1) WHEN 1.5 THEN 1 WHEN $1 THEN 2 END` runs there with `$1`
    integer, and the refusal alone would reject it.
  - Rows: the statements of `fuzz/p.in` with 17.11's answers in `pg/out/p.out`.
- **C-2m-F9 (P: the privilege part is risk tier R, §5; predates this card; need not
  close before C-5).** Which relation a 42501 names when several are denied in
  nested subqueries: 17.11 takes the inner sub-select first, this crate the outer
  (Re-gate 2; `pg/out/o.out`). No statement runs or fails otherwise. Either a
  spec row that says range-table order is ours, or the order of 17.11.

- **C-2m-F10 (P; predates this card; before C-5, with C-2m-F8; from
  nv3-C-2m-regate-2).** A parameter used where it stays undetermined, and given
  a type later. `SELECT $1 IS NULL, a = $1 FROM t` and `SELECT count($1), max(a + $1) FROM t`
  are 42P08 `could not determine data type of parameter $1` on 17.11 and bind
  here, base and tip, with a parameter node of type unknown in the tree. The
  other way round, `SELECT a = $1, $1 IS NULL FROM t`, runs there and here. Keeping
  the first type (C-2m-F8) does not refuse it: it needs a check of the finished
  statement. §3.3 does not say it (`pg/out/k.out`).

C-2m-F1, F2 and F3 stand as the card words them.

## Notes
- The rest of what differs from 17.11 in the 24,000 is the same at the base and
  belongs to open rows: names of a wildcard's columns (C-2l-F3), unknown items of
  an INSERT's source (C-2i-F5), and the order of faults (C-2k-F4).
- NIT: `check_ungrouped` keeps the address of every node it meets, where only the
  operands of later uses are asked for.
- Evidence: `~/.cache/nv3-review/gate-C-2m/` (`gate.out`, `fuzz/`, `pg/`, `mut/`); the
  re-gate's: `~/.cache/nv3-review/regate-C-2m/` (`fuzz/h.*`, `p.*`, `o.*`, `f.*`, `cmp.py`;
  `pg/out/p.out`, `o.out`, `f.out`, `flip.out`); the second re-gate's:
  `~/.cache/nv3-review/regate2-C-2m/` (`fuzz/gen3.py`, `cls.py`, `g3.*`, `k.*`, `*.rec`;
  `pg/out/r.out`, `k.out`).
