Card: C-2m
Class: core
Card-gate: P
Verdict: ESCALATE
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: nv3-C-2m-gate-1 (Claude Code session 744d7216-118d-4d62-be78-9cd6f6f7777a, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor any commit of the branch)
Date: 2026-12-21
Gate-exit: GATE EXIT=0
Commit: 4dcdf51f58098c24e047f65170abbe413f8df4c1
Mutants: 1 ORDER-KEY-REBOUND -> t_bind_names and t_order_reference and t_bind_cost_keys, 2 ORDER-KEY-ITEM-VISITED-TWICE -> t_bind_names and t_order_reference and t_bind_cost_keys, 3 ORDER-KEY-PLACE-IS-PROJECTION -> t_order_reference, 4 ORDER-POSITION-COUNTS-PROJECTIONS -> t_order_positions and t_order_reference, 5 GROUP-POSITION-COUNTS-PROJECTIONS -> t_order_positions and t_order_reference, 6 WILDCARD-COLUMN-KEY-REBOUND -> t_order_reference, 7 DISTINCT-REFERENCE-REFUSED -> t_order_positions and t_bind_names, 8 OPERAND-REBOUND-BETWEEN -> t_operand_once and t_bind_cost_keys, 9 OPERAND-REBOUND-IN -> t_operand_once and t_bind_cost_keys, 10 OPERAND-REBOUND-CASE -> t_operand_once and t_bind_cost_keys, 11 OPERAND-CLONED-NOT-REFERRED -> t_operand_once and t_bind_cost_keys, 12 OPERAND-LEAF-REFERRED -> t_operand_once, 13 OPERAND-NOT-READ-IN-EQUALITY -> t_operand_once, 14 OPERAND-READ-WITHOUT-ITS-COERCION -> t_operand_once, 15 OPERAND-EQUALS-ANYTHING -> t_operand_once, 16 PARAM-NUMBER-UNBOUNDED -> t_param_number, 17 PARAM-ZERO-AS-BEFORE -> t_param_number, 18 PARAM-GAP-NOT-UNDETERMINED -> t_param_number and t_bind_types, 19 GIVEN-TYPE-ZERO-DROPPED -> t_param_number, 20 TARGET-LIST-LIMIT-DROPPED -> t_target_list_limit, 21 TARGET-LIST-LIMIT-OFF-BY-ONE -> t_target_list_limit, 22 TARGET-LIST-KEYS-NOT-COUNTED -> t_target_list_limit, 23 TARGET-LIST-KEYS-COUNTED-TWICE -> t_target_list_limit, 24 TARGET-LIST-CHECKED-LAST -> t_target_list_limit, 25 TARGET-LIST-CHECKED-EARLY -> t_target_list_limit, 26 TARGET-LIST-ARM-LATE -> t_target_list_limit, VECTOR-SIZED-BY-NUMBER -> t_param_number, G01 NESTED-HOLDER-NOT-TAKEN-SAME_AS -> UNCAUGHT, G02 CASE-OPERAND-READ-AS-COMPARISON -> UNCAUGHT, G04 GROUP-PLACE-IS-FIRST-OF-WILDCARD -> t_order_positions and t_order_reference, G05 ORDER-KEY-TYPE-WRONG -> t_bind_names and t_order_reference, G06 UNDETERMINED-NAMES-FOUND -> t_param_number and t_bind_types, G07 ATOI-WRAPS -> UNCAUGHT, G08 SELECT-ORDER-EXPR-NOT-A-ROOT -> UNCAUGHT, G08b QUERY-ORDER-EXPR-NOT-IN-RECORD -> t_priv_check and t_priv_record, G09 GROUP-KEYS-NOT-COUNTED -> t_target_list_limit, G10 VALUES-NOT-LIMITED -> t_target_list_limit, G12 CASE-HEAD-NOT-DETERMINED -> t_operand_once, G13 GROUPED-LATER-USE-NO-HOLDER -> t_operand_once, G14 DISTINCT-NOT-TESTED -> t_bind_names and t_operand_once, G15 IN-PARAM-NOT-DETERMINED -> t_operand_once, G16 POSITION-PAST-LAST -> t_bind_names, G18 CHECK-HOLDER-NOT-UPDATED -> UNCAUGHT, G18b GROUPED-HOLDER-NOT-UPDATED -> UNCAUGHT, G19 PARENTHESES-KEYS-LOST -> t_target_list_limit, G20 CASE-NOT-A-HOLDER -> UNCAUGHT, G21 LATER-USE-TYPE-IGNORED-IN-CHECK -> t_operand_once
Followups: C-2m-F4, C-2m-F5, C-2m-F6, C-2m-F7

## Summary
The code is sound and I found no defect in it that the card brought. The
verdict is ESCALATE for one reason: the ruling on E1 does not hold for a simple
CASE. It allows the loss of an entry that **repeats** an earlier one and says
any other difference is a REJECT. A CASE whose operand holds a subquery loses an
entry that repeats nothing, and the first denial changes with it.

17.11 sides with the tip on this and no fix to the code is wanted. The
card's text and its result cannot both hold, so the ruling is the
orchestrator's to change, not this gate's to read more widely.

**If D-8 is amended as below, everything else here is MERGE-WITH-FOLLOWUPS on
this same commit, with no code change.**

## The ESCALATE: E1 and the simple CASE
**What differs.** At the base `bind_case` bound the operand a first time only to
find the common type, and threw the expression away. Its range-table entries
stayed, and since no column reference of it was left in the statement, the
record had them with an **empty** SELECT set. The tip binds the operand once, so
they are gone.

`SELECT a FROM t WHERE CASE (SELECT u.a FROM u, tv LIMIT 1) WHEN 1 THEN true END`

| | Record, repeats dropped |
|---|---|
| Base | `t {1}`, `u {}`, `tv {}`, `u {1}` |
| Tip | `t {1}`, `u {1}`, `tv {}` |

- `u {}` is not a repeat of `u {1}`: the columns differ. And the kept entries
  stand in another order.
- The first denial moves. A role with SELECT on `t` and on `u (d)` alone is
  denied on `tv` at the base and on `u` at the tip.
- **How far it goes.** 1,500 generated statements with a subquery in a CASE's
  operand: 1,075 differ after the repeats are dropped, 392 in the first denial
  for one of the 13 role and catalog set-ups tried.
- **No statement runs that was denied, and none is denied that ran.** An entry
  with an empty set asks for SELECT on any one column, which the kept `u {1}`
  implies. Every changed denial is one 42501 for another.
- **17.11.** The 408 changed denials were run there as those roles: it names the
  tip's table in 333 and the base's in 75. For the statement above it names `u`,
  as the tip does.

**Why it was missed.** The implementer compared the CASE towers by count only,
and Work 0 lists no CASE with a subquery. RESULT's "so is the set of relation
entries with their columns" is wrong for this construct.

**What the ruling needs.** One sentence in D-8: a simple CASE's operand was also
bound once at the base for its type alone and discarded, so the entries of that
binding, whose SELECT sets are empty, go too, and which 42501 comes first may
change where one of several relations of the operand is denied. No row pins the
base's order.

## Point 1: the rest of E1 is proved
Every statement was bound at the base and at the tip: 24,000 general ones, 1,500
for each of ORDER BY, BETWEEN, IN and CASE with subqueries.
- **ORDER BY (by position, by name, DISTINCT, beside a wildcard), BETWEEN and
  IN:** with the repeats dropped, entries and order are equal in every statement
  that holds no CASE, and the first denial is equal in every one.
- **Functions:** equal, in order, in every statement, CASE included.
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
  remain are the base's too (C-2m-F3, F4, F5, and older rows).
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
  - the record of a CASE whose operand holds a subquery, as D-8 is amended.
- **C-2m-F7 (S; brought by this card; need not close before C-5).** A BETWEEN's
  operand with a type modifier past the limit gives its WARNING twice on 17.11
  and once here.

C-2m-F1, F2 and F3 stand as the card words them.

## Notes
- The rest of what differs from 17.11 in the 24,000 is the same at the base and
  belongs to open rows: names of a wildcard's columns (C-2l-F3), unknown items of
  an INSERT's source (C-2i-F5), and the order of faults (C-2k-F4).
- NIT: `check_ungrouped` keeps the address of every node it meets, where only the
  operands of later uses are asked for.
- Evidence: `~/.cache/nv3-review/gate-C-2m/` (`gate.out`, `fuzz/`, `pg/`, `mut/`).
