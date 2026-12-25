Card: C-2z
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: C-2z gate (Claude Code session 2e0c17aa-3374-48c0-b7b6-3860251a6ac1, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card, its prototype nor the code)
Date: 2026-12-25
Gate-exit: GATE EXIT=0
Commit: 3e3b5c5c8612d551268026bd84b698cdaca413a2
Mutants: LEFT-UNCONVERTED -> t_set_conversions+t_set_shapes, RIGHT-UNCONVERTED -> t_set_conversions+t_insert_source, RESULT-KEEPS-LEFT-TYPE -> t_set_conversions+t_set_shapes+t_bind_common, TYPMOD-CONVERTED -> t_bind_types+t_insert_source, CONVERSION-WITH-TYPMOD -> t_bind_types, DISTINCT-IN-LIST -> t_set_conversions, GROUP-BY-IN-LIST -> t_set_conversions, ORDER-BY-IN-LIST -> t_set_conversions+t_order_reference, LIMIT-IN-LIST -> t_set_conversions, FETCH-IN-LIST -> t_set_conversions, IN-UNCONVERTED -> t_bind_types+t_priv_record, SET-COLUMN-OF-A-TABLE -> t_set_conversions, RECORD-FIRST-LEFT -> t_priv_record, RECORD-LATER-LEFT -> t_priv_conversions, RECORD-RIGHT -> t_priv_conversions, RECORD-IN -> t_priv_record, RECORD-DISTINCT -> t_priv_record, RECORD-IN-OWN-TYPE -> t_priv_record, UNKNOWN-OUTPUT-KEPT -> t_set_conversions, TYPED-COLUMN-LATE -> t_set_conversions, NULL-WITHOUT-LENGTH -> t_priv_check, C19 (declared equal) -> UNCAUGHT, C20 (declared equal) -> UNCAUGHT, G-SELECT-FROM-LEVEL -> t_insert_source, G-SELECT-FROM-FIRST-COLUMN -> t_insert_source, G-OUTPUT-NOT-TYPED -> t_insert_source, G-OUTER-LIST-STALE -> t_insert_source, G-NESTED-IMPLICIT -> t_array_operands, G-ROWS-FIRST-TWO -> t_array_operands, S-LEVEL-MINIMUM-ALONE -> t_priv_gaps, OWN-SET-OUTPUTS-OF-FIRST -> t_set_conversions, OWN-NAMES-OF-LAST -> t_key_names, OWN-UNKNOWN-FIRST-LIST-ONLY -> t_set_conversions, OWN-UNKNOWN-SELECT-LIST-KEPT -> t_set_conversions, OWN-PLAIN-SHALLOW -> t_set_conversions, OWN-PLAIN-VALUES -> t_insert_source, OWN-CONTEXT-EXPLICIT -> t_bind_types, OWN-CONVERSION-FUNCTION-LOST -> t_priv_conversions, OWN-RECORD-RIGHT-AFTER -> t_priv_conversions, OWN-RECORD-LEFT-AFTER -> t_priv_conversions, OWN-DISTINCT-ALWAYS -> t_priv_gaps, OWN-FAILURE-NAME (equal) -> UNCAUGHT, OWN-CAST-BODY-CALLS (equal) -> UNCAUGHT, OWN-PAIRS-OUTPUTS (equal) -> UNCAUGHT, GATE-PLAIN-OUTER-CLAUSES-ONLY -> t_insert_source, GATE-STEP-READS-FIRST-TYPE -> t_set_conversions, GATE-RESULT-TYPMOD-LOST -> t_insert_source, GATE-UNKNOWN-AT-FIRST-COLUMN -> t_set_conversions, GATE-CASTS-SWAPPED -> t_set_conversions, GATE-DISTINCT-FIRST-COLUMN -> t_priv_gaps, GATE-IN-OWN-TYPE-NODE-TYPES -> t_priv_conversions, GATE-INSERT-UNKNOWN-OUTPUT-STALE (C-2z-F1) -> UNCAUGHT, GATE-RECORD-LATER-LEFT-AFTER-RIGHT (order alone, T-3) -> UNCAUGHT, GATE-RECORD-IN-AFTER-SUBQUERY (order alone, T-3) -> UNCAUGHT
Followups: C-2z-F1, C-2z-F2, C-2z-F3

No defect of the card's code was found. In 23,196 random statements of my own none gives or stores
other rows than PostgreSQL 17.11, and the record lacks no function that 17.11 denies.
Evidence: `~/.cache/nv3-review/C-2z-gate/`. "(vm)" marks a run on a test machine, each with `vm-rc=0`.

## Follow-ups

**C-2z-F1: a row for an uncaught mutant. Tests only, before C-5.** In `coerce_query_to_columns`, without
`output.r#type = *ty` for an unknown item, `INSERT INTO t (a) SELECT '1' LIMIT 1` goes under a SELECT that
reads a column of type unknown and converts it by I/O. The suite passes. The code is right. The row: that
statement's tree, `'1' integer` and no FROM subquery; a parameter in its place as well.

**C-2z-F2: 42804 names the wrong type with three inputs or more. Source, `bind/common.rs`; older than the
card (the same at its base).** `common_type` checks every category against the first input before the
candidate moves; 17.11 does both in one pass. `VALUES (1::int2), (2.5), ('x'::text)`: 17.11 says `VALUES
types numeric and text cannot be matched`, ours `smallint and text`. The same in COALESCE, GREATEST, ARRAY
and CASE; UNION is right, since it takes two at a time. Code and refusal are the same.

**C-2z-F3: comments, words only, with the next card that edits `statement.rs`.** The docs of `Expr`,
`Expr::var_level` and `Expr::node` say "innermost level"; the value is the outermost (levels count from 0
at the outside), as `subquery_level` now says.

## The points asked

1. **Against 17.11** (statements run here in one container; the merged tree and the base probed (vm)).
   g1 12,000 (seed 4242601), g2 8,000 with faults (98117), g3 the 3,196 of them with parameters, their
   values corrected; 100 by hand. The probe, the evaluator and the tree comparison are the author's
   tools, read first; the statements are mine.

   | | Base | Tip |
   |---|---|---|
   | g1, g2: other count or values | 92 | 0 |
   | g1, g2: fails here only | 66 | 0 |
   | panics, g1 to g3 | 0 | 0 |

   - Each answer at bind (code, message, columns, types, parameters) is the same on base and tip.
   - Trees at the tip: what differs is a typed NULL's length node or a relabel, an unknown item typed in
     place, a SELECT that only relabels, and 38 where the tool prints LIMIT and FROM in another order.
     Another 466 statements the tree tool could not read (each one I looked at is an
     UPDATE of the empty table `z`, so its rows say nothing either); only their answers at bind are compared.
   - 12 statements bind here and not there: `timestamp` literals the test double does not read. Other
     faults differ by the parser's known limits, by 22P02 for 22007 of a date, and by F2.
   - In four statements 17.11 fails while it folds a constant over a scan that gives no row. In 36 both
     fail at run time, each with another error; in 20 of those 17.11 only refused my surplus parameter.
2. **Privileges.** 2,500 statements (seed 550077), 50 functions revoked one at a time: 5,601 refusals on
   both, **0 on 17.11 alone**. 1,541 are refused here alone, the known stricter side.
3. **The merge** with f86dfc0d: clean as text (tree d62e94a6). The merged tree (vm): the whole workspace and
   its tests build, nucleus-sql passes 60 of 60 in 12 binaries, clippy, fmt and wasm32 are clean.
4. **Mutants** (vm), each over the whole suite, a pristine pass before and after each half: 54, of which 46
   are caught. The author's three uncaught ones are equal to the original:
   - OWN-FAILURE-NAME: `common_type` refuses, with 42846, each known input that has no implicit conversion
     to the type it gives, and asks the same `cast` rows as `conversion`. The text cannot be reached.
   - OWN-CAST-BODY-CALLS: asked of 17.11, the one cast whose function is of language SQL is circle to
     polygon, and that is explicit.
   - OWN-PAIRS-OUTPUTS, by reading: a subquery's outputs are a copy of its body's, and `whole` compares
     what they are made of: a SELECT's or VALUES' own outputs, a set operation's leftmost operand and
     common types.
   C19 is equal too: no implicit cast by I/O exists on 17.11 but from three statistics types.
5. **Acceptance.** 1 to 7 pass (vm; 2: 60 of 60, 3: 32 passed). 9, 10 and 11 pass here. 8 passes here in
   204 s, at the third attempt: the first two met the 300 s limit at loads of 65 and 135, with
   dependencies still to build. 12: the fresh gate, scaffold and gate script f86dfc0d, exit 0.

Scope: the 11 files are all in Touch only; `lib.rs`, `parse.rs`, `types.rs`, `error.rs` and `bind/common.rs`
are unchanged. Not run again: the author's sets, the cost and the stack figures.
