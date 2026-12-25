Card: C-2w
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: C-2w second gate (Claude Code session 89686f3f-b434-4850-a0b5-84d195d11ce1, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code)
Date: 2026-12-25
Gate-exit: GATE EXIT=0
Commit: a40464457adca8f8d47d5599c91389d150628bed
Mutants: G-NEGATOR-OF-OP-ALONE -> t_priv_gaps, G-ANY-OF-EQUALITY-ALONE -> t_priv_gaps, G-FROM-FIRST-ITEM -> t_priv_gaps, G-VALUE-SUBQUERY-ROOT-ONLY -> t_priv_gaps, S-ITEM-SUBQUERIES-UNSEEN -> t_priv_gaps, S-FROM-NEVER-ENTERED -> t_priv_gaps, S-JOIN-RIGHT-UNSEEN -> t_priv_gaps, S-JOIN-LEFT-UNSEEN -> t_priv_gaps, S-NODE-SUBQUERIES-UNSEEN -> t_priv_gaps, S-FIRST-SUBQUERY-ROOT-ONLY -> t_priv_gaps, S-LEVELS-NOT-GATHERED -> t_priv_check+t_priv_gaps+t_priv_record, S-AGGREGATE-OWN-CLAUSES-ONLY -> t_priv_gaps, S-AGGREGATE-ANY-LEVEL-LOST -> t_priv_check, S-ANY-LEVEL-EXACT -> t_priv_gaps, S-ITEM-COLUMNS-OF-LEVEL -> t_priv_gaps, S-READ-MARKED-ALWAYS -> t_priv_gaps, S-READ-BY-THE-ANY -> t_priv_gaps, S-MERGED-SOURCE-UNREAD -> t_priv_gaps, S-FOLLOWED-BY-ENTRY -> t_priv_gaps, S-SETOP-REST-FROM-UNSEEN -> t_priv_gaps, K-CLASS4 -> t_priv_gaps, K-NEGATOR -> t_priv_check+t_priv_gaps+t_priv_record, LIST-FUNCTIONS-LEFT-TO-THE-CLOSURE -> t_priv_record, S-LEVEL-MINIMUM-ALONE -> UNCAUGHT, OWN-MERGED-BY-NUMBER -> UNCAUGHT, G-TIES-OUTERMOST-KEYS -> UNCAUGHT, S-LEVELS-LATE -> UNCAUGHT, S-SIDE-SUBQUERIES-UNSEEN -> UNCAUGHT, S-AGGREGATE-FIRST-ARG -> UNCAUGHT, S-READ-NEVER -> UNCAUGHT, F1-LEVEL-IGNORES-SUBQUERIES -> UNCAUGHT, F1-LEVEL-ALWAYS-ZERO -> UNCAUGHT
Followups: C-2w-F1, C-2w-F2

R1, R2 and R3 are repaired, and as a class: one walker now enters subqueries and their FROM. No record of
8,846 random statements of the gate's own lacks a function that 17.11 checks; at 010ee7b5, 215 did. One
wrong mutant of the repair is not caught by the tests (F2); the code itself is right there.
Evidence: `~/.cache/nv3-review/gate-C-2w-r2/` (NOTES.md; `r2.py`, `r4.py`, `kinds.py`, `set/`, `out/`, `log/`).

## The points asked

1. **The walks.** All read. One is missing from the implementer's table: `own_column`/`exempt_array`
   (`priv.rs`), which enters a FROM subquery and reads the first arm alone of a set operation. Harmless:
   it only leaves an array's functions to the closure, which holds them; taking them all out of it changes no
   function in the gate's four sets asked, only the order (`t_priv_record`). The four "no" rows are right:
   `subquery_side_equality` decides order alone (0 records changed), the two `for_each_expr` walks have a
   caller that takes the range table, and `subquery_level` is F1 (point 4).
2. **Missing records: none.** Two generators, new seeds and shapes: SELECT, INSERT with ON CONFLICT, UPDATE,
   DELETE, RETURNING, HAVING, set operations, VALUES, joins and USING, 2 to 4 levels deep. 17.11 was asked
   first, under five planner settings.

   | Set | Compared | Missing at 010ee7b5 | Missing here |
   |---|---|---|---|
   | a1k, b1k: random, seed 777013 | 2,443 | 17 | 0 |
   | a2k: random, seed 777014 | 2,218 | 15 | 0 |
   | a3k: random, seed 777015 | 2,214 | 15 | 0 |
   | c4k: class 4 by force, seed 4711 | 1,224 | 143 | 0 |
   | d1k: timeouts of a2k, a3k and c4k, on small tables | 747 | 25 | 0 |
   | Total | 8,846 | 215 | 0 |

   Two statements (a1k 941, a3k 1990) first looked missing, the plan having changed between two questions. A
   role that holds exactly the recorded functions runs both, under all five settings. 329 statements stayed
   unanswered by the 15 s limit; they are not counted. The slice refuses LATERAL, WITH and window functions.
3. **Recorded and not needed** (upper bound: "not needed" is under the settings asked). The rework adds one to 28
   statements of a2k, 34 of a3k and 737 of c4k. Each function was put to its cause by taking class 4, the
   negators and rule i's aggregates out in turn: 796 of the 799 are class 4, and 3 are a DISTINCT aggregate in a
   column no one reads, the divergence ruled on (read: a2k 705, a3k 386 and 669). In one of the 796 (c4k 947)
   `byteaeq` is recorded by both paths. No other kind from the rework. Of the card as a whole, 62 functions
   more are neither: every one of those statements holds WITH TIES, and in the nine shortest, read, it stands in an
   EXISTS or in an output no one reads, whose limit 17.11 drops. The card names the EXISTS form (19 of `en`) but its
   order that nothing grows "beyond the two kinds" does not: the spec's list should name both forms.
4. **F1 is harmless.** `var_level` is read of column nodes alone, or by `statement.rs` of merged columns,
   which hold no subquery; the operand copy in `bind/expr.rs` is not read as a level. Shown too: with
   `subquery_level` ignoring subqueries, or always 0, all 12 test binaries pass and not one record of a2k, a3k,
   c4k and d1k changes. The doc comment stays untrue: C-2w-F1.
5. **Mutants,** 32 switches on one fresh extract, pristine before and after. Round 1's four survivors are
   caught. The implementer's three "equivalent" ones hold: OWN-MERGED-BY-NUMBER, G-TIES-OUTERMOST-KEYS and
   R-LEVELS-LATE (here S-LEVELS-LATE) change no record of the four sets; the fourth, R-SIDE-NOT-BELOW (here
   S-SIDE-SUBQUERIES-UNSEEN), is order only, and changed none either. S-AGGREGATE-FIRST-ARG is equivalent in the
   slice (`string_agg`'s two arguments have one type), S-READ-NEVER costs time alone. **S-LEVEL-MINIMUM-ALONE
   is wrong and uncaught:** it changes the functions of 39 statements, and 17.11 needs one lost in 27.
6. **Cost and stack.** User CPU, least of 3 by turns, 010ee7b5 -> tip: FROMs 16 deep over 6,000 calls 0.348
   -> 0.373 s; 2,000 FROM items in an output 0.142 -> 0.107; the same in the ANY 0.137 -> 0.099; 400 joined
   subqueries 0.146 -> 0.117; 1,200 outer aggregates 0.092 -> 0.121; 1,200 UNION ALL arms 0.326 -> 0.354; 800
   ANYs 0.327 -> 0.360. Doubling the size shows no square. Stack the same on nine shapes, in release. Both
   on the implementer's release binaries, whose sources are those of the commits. The host was shared, load 60 to 120.
7. **The chain.** With C-2x (6be0b89e) and C-2y (4b46c3fe) the merge is clean. With C-2z (3ee8a5e4) there are
   **two conflicts in `priv.rs`**: the import list (take the union, `Rte` included), and C-2z's new `compared_type`
   beside the deleted `columns_within` (keep `compared_type`, `column_read` and `distinct_arguments`; drop
   `columns_within`). On all three trees all 12 test binaries pass, the rows of round 1 and of the rework
   included. With C-2z, a2k and c4k compared again: 3,442, none missing.
8. **Scope and Acceptance.** The branch over C-2v's 3db795ff touches only files in Touch only; no `unsafe`,
   `unwrap`, `expect` or panic in the added source. Acceptance on a fresh clone at the
   tip: lines 1 to 11 pass at the first try (line 2: 12 result lines, 50 passed, 0 not ok; line 3: 3 passed; line
   4: 1 passed; line 8: 243 s, its release dependencies built in the same run). Line 12 is the gate run below.

## Follow-ups

- **C-2w-F1** (the implementer's finding): `subquery_level` (`statement.rs`) misses an outer column that stands
  in a FROM subquery alone, against its doc. Correct the comment or enter the FROM. Before any code reads the
  `var_level` of a node that is not a column.
- **C-2w-F2** (tests only): a row with DISTINCT aggregates of two arguments at two levels and of two types, for
  S-LEVEL-MINIMUM-ALONE (rule i looks for its aggregates only at the outermost level that has one). a2k 1034 can
  be cut down: `string_agg(DISTINCT q3.ctext, ',')` in a FROM subquery's HAVING, `string_agg(DISTINCT
  q5.cbytea, q5.cbytea)` in the HAVING of an ANY's subquery beside it; the mutant loses `texteq`. With the next
  card that changes `select_equalities`, and before C-5.

NIT: the four rework commits' trailers read `Claude Code`, not the model COMMON asks for.

**Outside the card:** 115 of 6,000 statements of a first draft set, EXCEPT ALL or UNION ALL with an INTERSECT of
parenthesized queries, get `XX000 no statement 18446744073709551615 in the query string` here. It is older than
the card (the same 115 on a build from before C-2v) and gone on the merge with C-2z. A refusal, not a gap.

**The gate run:** the scaffold's fresh-gate.sh, taken at c9083254da67f7e534f9905a87cc4b89b7e225ec.
`fresh-gate: base c9083254da67f7e534f9905a87cc4b89b7e225ec`; last line `GATE EXIT=0`. First run.

**Not run:** the implementer's 51 mutants and his and the author's sets again; the 2,467,921 saved statements;
parallel plans and tables of other sizes, the small ones of d1k excepted; the stack in debug; release builds
of the gate's own for the cost.
