Card: C-2p
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: nv3-C-2p-gate-1 (Claude Code session 001c39ee-62aa-4ae8-8e32-1da834a8cbc2, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code)
Date: 2026-12-22
Gate-exit: GATE EXIT=0
Commit: 0e6ea92fa89970e13b8e6cd674fad1dec10d65f2
Mutants: 1 TIES-WITHOUT-ORDER -> t_limit_options, 2 TIES-ORDER-OWN-ONLY -> t_limit_options, 3 TIES-SKIP-LOCKED -> t_limit_options, 4 SKIP-LOCKED-LATER -> t_limit_options, 5 LIMIT-OPTIONS -> t_limit_options, 6 OPTIONS-FIRST -> t_limit_options, 7 TIES-AFTER-BODY -> t_limit_options, 8 TIES-DROPPED -> t_limit_options, 9 FETCH-WORD -> t_limit_options, 10 SHARE-WORD -> t_limit_options, 11 QUALIFIED-LOCK -> t_limit_options, 12 OWN-SCOPE-CLOSED -> t_limit_scope, 13 OWN-COLUMN-BOUND -> t_limit_scope, 14 OUTER-COLUMN-REFUSED -> t_limit_scope, 15 OWN-COLUMN-SHALLOW -> t_limit_scope, 16 FROM-SUBQUERY-SKIPPED -> t_limit_scope, 17 VARIABLES-BEFORE-TYPE -> t_limit_scope, 18 LIMIT-BEFORE-OFFSET -> t_limit_scope, 19 LEVEL-LEFT-OPEN -> t_limit_scope and t_bind_surface and t_bind_cost_counts, 20 SET-OPERATION-SCOPE -> t_limit_scope, 21 VALUES-NO-SCOPE -> t_limit_scope, 22 AGGREGATE-PLACED -> t_limit_scope, 23 PLACE-OF-LIMIT -> t_limit_scope, 24 CLAUSE-ON-BODY -> t_limit_options, 25 JOINS-LOST -> t_bind_limits and t_bind_names and t_bind_surface and t_param_undetermined_node and t_priv_check and t_priv_record, G2 SCOPE-IF-INNERMOST-COUNTS -> t_limit_scope, G3 QUALIFIED-NAMES-LOST -> t_limit_scope, G4 MERGED-ITEMS-LOST -> t_limit_scope, G6 UNKNOWNS-BEFORE-COUNTS -> t_param_clause_order, G7 FIRST-LOCK-ONLY -> t_limit_options, G8 OPTIONS-ON-LIMIT-ONLY -> t_limit_options, G9 QUALIFIED-BEFORE-CHECK -> t_limit_options, G10 SUBQUERY-ENTRY-LIMIT -> t_limit_scope, G11 OUTER-LEVEL-ALSO -> t_limit_scope, G12 SKIPS-RESET -> t_limit_options, G13 LOCK-NAME-WRITTEN -> t_limit_options, G14 VALUES-ONE-COLUMN -> t_limit_scope, G1 SCOPE-IF-OUTERMOST-COUNTS -> UNCAUGHT (F5), G5 PLACE-BEFORE-NESTED -> UNCAUGHT (no answer changes), G15 JOIN-ON-PLACE -> UNCAUGHT (no answer changes), G16 HAS-AGGREGATE-KEPT -> UNCAUGHT (no answer changes)
Followups: C-2p-F1, C-2p-F2, C-2p-F3, C-2p-F4, C-2p-F5

## Summary

I found no defect in the card's code. LIMIT and OFFSET read the column 17.11 reads
in every statement of mine that both bind. No statement that 17.11 and the base bind
alike is answered otherwise, and nothing panics. What still binds here and is a
syntax error there is the pin's loose reading of OFFSET and FETCH. It is older than
the card, and it loses no count, no WITH TIES and no lock (F3). One of my mutants
shows a missing row (F5, tests only).

## The numbered points

"17.11" is the pinned image. Bound columns were compared through its deparse of the
statement as a function body, `pg_get_function_sqlbody`, which covers INSERT, UPDATE
and DELETE as well as SELECT. Where FROM items share an alias, each carries a marker
column of its own, so a reference to the wrong one of two shows.

**1. The class.** 124,787 statements: every sequence of up to two of 49 phrases in
14 places, samples of three, phrases at each of up to four pairs of parentheses, one
token added, dropped, replaced or swapped in ten valid tails, and UPDATE, DELETE,
VALUES, TABLE and aggregate arguments.
- Both bind: 9,467. In the 9,425 that 17.11 can deparse, the numbers of OFFSET,
  LIMIT and WITH TIES are 17.11's in all. **No part is silently dropped.** Whether a
  lock is held differs in 76; those I looked at lock a FROM item that is a VALUES
  list, which has no relation, or are a FROM alias that only the pin accepts.
- Bound here, refused there: 2,480, each of them at the base too. All of them:

| Form | Example | |
|---|---|---|
| OFFSET with a full expression before ROW or ROWS | `OFFSET 1 + 1 ROWS` | F3 |
| FETCH without FIRST or NEXT | `FETCH 2 ROWS ONLY`, `FETCH ROW ONLY` | F3 |
| FETCH without ROW or ROWS | `FETCH FIRST 2 ONLY`, `FETCH FIRST 2 WITH TIES` | F3 |
| FETCH without ONLY or WITH TIES | `FETCH FIRST 2 ROWS`, `FETCH FIRST 2` | F3 |
| OFFSET after FETCH and a lock | `FETCH FIRST ROW ONLY FOR UPDATE OFFSET 1` | C-2o-F1 |
| a reserved word as an alias before the clause | `FROM t ONLY LIMIT 1` | C-2o-F1 |
| a NULL count with WITH TIES | `FETCH FIRST NULL ROWS WITH TIES`, 2201W | Limit 6 |

  A FETCH without its last words is read as ONLY, which is what it can only mean.
- Run there, refused here: 4,875, all closed: FOR NO KEY UPDATE, FOR KEY SHARE, FOR
  READ ONLY, OF with two names, `FETCH FIRST (1 + 1)` or `-1`, TABLE, ARRAY
  subqueries, ORDER BY in an aggregate, a whole-row sort key.

**2. The level.** By reading: the level is pushed once, in `bind_query_inner`, and
popped before the `?` of `bind_counts`, so on error too. `closed_level` is taken after
the one `bind_set_expr` there; every inner query has ended by then, and a body that
is one SELECT has just written it. `bind_select` pops on its error path only, its
inner function on success only. The readers of `Level.outputs` are `find_bare` and
nothing of ORDER BY's: that level is popped before this one is pushed.
- Columns, seed 880301, 120,000 statements (subqueries up to three deep in LIMIT,
  OFFSET, ON, WHERE, the select list; INSERT, UPDATE, DELETE): 11,367 bind on both,
  **the same columns in 11,367**; bound here only: 0. The base bound 2,189 that
  17.11 refuses.
- With USING, seed 880302, 30,000: 3,173 bind on both. 2,538 are exactly alike. In
  the other 635 the binder's set holds only join columns named `a` besides 17.11's:
  the join's own comparisons and expansions, which the deparse prints as USING.
- `var_level` equals the level of its entry in every column reference of these
  sets. `BoundSelect.level` is read in priv.rs, always against levels of the same
  binding; the privilege and function records of base and tip are equal in every
  statement both bind (four sets, 52,034 statements).
- Hunt list 2, 4, 5: 18,072 written-out statements (12 joins by 15 names by 15
  counts by 5 places; ON CONFLICT, RETURNING, targets; parameters with and without
  types). Not one is right at the base and binds otherwise here; what differs from
  17.11 is C-2p-F1, or `s2.t`, which my 17.11 schema lacks.

**3. R1: confirmed, left by OP-1 and Limit 6.** I ran all 152 again, on my own
binaries and a fresh 17.11: each is refused by 17.11, the base and the tip. 108 keep
42601; 42 become 42P10, one 42702, one 42703. My own sets give 101 more of the
kind (94, 3, and 4 whose other fault is F4's 42P01 or 42702), all refused on all
three sides. None binds anywhere.

**4. Must be zero: 0, and 0 panics.**

| Set | Statements | Base and 17.11 bind alike, tip otherwise | Panics |
|---|---|---|---|
| options (point 1) | 124,787 | 0 | 0 |
| columns, seeds 880301 and 880302 | 150,000 | 0 | 0 |
| the implementer's generator, seed 990417 | 120,000 | 0 | 0 |
| written out | 18,072 | 0 | 0 |
| joins (point 6), seed 660011 | 200,000 | 0 | 0 |
| saved sets of C-2n and C-2o, a sample | 491,904 | 0 (871 changed, 17.11 refuses all 871) | 0 |

The sample is 300,000 of the 596,069 distinct saved statements with a row limit or a
lock, and 191,904 of the others.

**5. The deviations: accepted.** `lock_words` replaces two equal matches with one,
in lines the card edits. FETCH FIRST ROW ONLY has no expression, so nothing can need
the scope; the pin takes only a literal or a parameter as FETCH's count in any case.
The changed doc link names the function that now binds the counts.

**6. A name in a join's ON: refused, never bound wrongly.** 200,000 statements, seed
660011: ON conditions over nested and parenthesized joins, subqueries in ON and FROM
subqueries beside them, up to three queries deep, with aliases repeated between
siblings and outer queries. Both bind 57,636, **the same columns in all**; bound here
only: 0; bound there only: 3,254, every one a 42P01 `invalid reference`.
- By reading: `find_bare` passes over a closed level and goes outward, as 17.11
  does, so a bare name binds rightly. `find_named` and `find_relation` stop at the
  first item of the name, open or not, and can only err.
- LATERAL is refused by the slice (0A000). USING names no outer column.
- The card did not make it worse; its form is only reached from LIMIT too. F4 fails
  closed and **need not close before C-5**. When LATERAL comes, it must.

## Rulings on the card's text

- **D-7** holds with the implementer's list; the F3 forms are not in the sets it names.
- **Limit 3, "no copy of a level's columns":** true of a SELECT. A VALUES list's
  output columns are copied once per query, as `bind_output_order` copies them. Six
  statements of nested, wide and repeated counts take the base's time and nodes.
- **D-2's "always taken"** is a safeguard no statement can show: a level left over
  would be written again before it is read.

## Mutants

Fresh extracts, never the worktree; the unchanged source passed all 13 binaries
before and after. The card's 25: all caught, each by the test it names. Of my 16, 12
are caught. G1, G5, G15 and G16 also survive the whole crate suite. For three of them no
answer can change, by reading: a nested aggregate of the query itself is refused at
the inner one first (G5), no column is of an ON scope's own level (G15), and the
flag is read before the level is kept (G16). G1 is F5.

## Gate runs

`fresh-gate.sh` from the scaffold, 264e862c87cca29345a93802a2288c637a6d9c23: base
the same, `checks passed (5211 files hashed in 1.76 s)`, rc 0, last line
`GATE EXIT=0`. `enforcement-tests` was skipped by the gate itself (no `scripts/` or
`tools/` change). Acceptance lines 1 to 11 in a clone of my own: rc 0 each, line 8
under `ulimit -v 10485760` and `timeout 300`. Line 12 is the fresh gate. Scope: five
files, all in Touch only; no unsafe, no new panic path outside tests. The deepest
LIMIT towers the parser admits need the same stack at base and tip.

**Not run:** the saved sets in full (the sample above); the wire protocol's Parse.

## Follow-ups

- **C-2p-F1 (P, SERIOUS, predates, BEFORE C-5).** As queued (card C-2s). My sets meet
  it in WHERE, UPDATE's SET, RETURNING, ON CONFLICT and OFFSET; the card's new
  refusal is not part of it.
- **C-2p-F2 (S, spec text, not before C-5).** As queued.
- **C-2p-F3 (P, predates, not before C-5).** Four forms bind here and are 42601
  there: OFFSET with more than a c_expr or a signed number before ROW or ROWS; FETCH
  without FIRST or NEXT; without ROW or ROWS; without ONLY or WITH TIES. The tree
  does not keep the last three, so the check belongs in the token pass; `OFFSET -1
  ROWS`, `OFFSET (1 + 1) ROWS` and `FETCH FIRST ROW ONLY` must go on binding. No
  count is lost or changed. One card with C-2o-F1's `FETCH … FOR UPDATE OFFSET 1`.
- **C-2p-F4 (P, predates, not before C-5: it fails closed).** A qualified name whose
  qualifier is a closed sibling, in a join's ON or in a FROM subquery, must be sought
  further out before it is refused. The error stays 42P01 with its text when no outer
  query has it. Three- and four-part names alike.
- **C-2p-F5 (S, tests only, this card's code, not before C-5).** No row holds an own
  column in a count that only an inner pair of parentheses has. Rows, which the tip
  answers as 17.11: `(SELECT a FROM t LIMIT a) FOR UPDATE` and `SELECT 1 FROM ((SELECT
  a FROM t LIMIT a)) x`, both 42P10 of LIMIT; `(SELECT a FROM t OFFSET a) ORDER BY a`,
  42P10 of OFFSET.
