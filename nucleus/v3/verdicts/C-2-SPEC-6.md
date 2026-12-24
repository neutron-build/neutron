Card: C-2-SPEC-6
Class: spec
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: C-2-SPEC-6 first gate (Claude Code session baabd681-6bfe-4c3d-882c-c0366cf293f7, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the text, nor C-2u's)
Date: 2026-12-24
Gate-exit: GATE EXIT=0
Commit: 6eca36cfa68671a774967e66c6a5ebcac0f7984e
Mutants: n/a
Followups: C-2-SPEC-6-F1, C-2-SPEC-6-F2

Two sentences are false on 17.11 or on C-2u's tip, and a later card would build on them. The rest of
draft 6 held: about 660 statements, those draft 6 adds or changes and some 75 of mine, were asked of
17.11 and of C-2u's tip (cdd6a850), and no other outcome contradicts the text.
Evidence: `~/.cache/nv3-review/gate-C-2u-4/`.

## The rework

**S1. §1.1, Evaluation (line 23): true of a select list only.** The text says that by its rule "the
bound tree gives 17.11's number of evaluations, its value and its division by zero" for nestings of
comparisons, AND, OR, NOT and the rest, constants being "the exception". Both generators behind it
and `t_operand_reads`' answers were asked in select lists alone. In WHERE, ON and HAVING 17.11's
planner orders the ANDed terms by cost and takes common terms out of an OR. Asked, with `v` counting
its calls, `t.a` 1 and `z.a` 0:

| Written | As a select item | As WHERE, ON or HAVING |
|---|---|---|
| `v(9) = 9 AND a = 2` | 1 evaluation | 0 (WHERE, and as ON); HAVING with `count(*) = 2` 0 |
| `1/a = 1 AND a <> 0` | 22012 | runs, no row |
| `(v(9) = 9 AND a = 2) OR (v(9) = 9 AND a = 3)` | 2 | 0 |
| `NOT (v(9) <> 9 OR a <> 2)` | 1 | 0 |
| `v(9) BETWEEN 1 AND 20 AND a = 2` | not asked | 0 |

C-5 is to be written on this sentence. Read as it stands it promises an error for the second row's
WHERE that 17.11 does not raise. Repair: say that the claim was observed for expressions of a select
list, that the terms of WHERE, ON and HAVING are reordered by 17.11's planner, with the second row's
pair, and that the bound tree claims nothing of their order.

**S2. §1.3, Order (line 61): not the order of the tip.** "The parse step raises the first of: a token
…, operator depth (54001), nesting (54001), a staged form … (0A000), any other syntax error (42601)."
On the tip:
- `SELECT a b c, ((…50 brackets…))` gives 42601, not 54001;
- `SELECT a FROM t FOR NO KEY UPDATE; SELECT ((…50…))` gives 0A000, not 54001.
Before the parser runs only more than 64 open brackets are counted; from 50 to 64 the parser meets
whichever fault stands first. Repair: name the two nesting refusals apart, and give each its place.

**S3. §1.3, The stack (line 64): a figure under the wrong statement.** 8,443 KiB in a debug build is
given for the syntax error under 46 brackets with 9,900 operators. Verdict C-2r has it for
`CREATE TABLE x AS SELECT 1 FROM ` with 44 levels of `(t CROSS JOIN ` and a chain of 9,999 cut off.
The limit is not touched. Alone this would be a nit; correct it in the same pass.

The sha256 and the numstat lines of the card's Acceptance move with the repair.

## The points

**5. Width and truth.** The sentences the author of C-2u lists: L109 (the name of `x::t`) is right in
the spec; the code is wrong for scalars, C-2u-F8. L121, L194 to L197 and L272 agree with the code read
and with their statements. L192 is loose, F2 below. What does not match in the 660 is what the text
itself names as outside the slice or stricter, or a table my set-up lacked (42P01), which I did not
ask again.

**6. §1.1 and §5.1.** §1.1: S1, and F2 for constants that decide. §5.1 holds: with one function
revoked at a time 17.11 denies `textnlike` for a CHECK, a generated column and an SQL body with a NOT
over a LIKE, `textregexne` for a default, `int4eq` for `INSERT INTO t(c) SELECT i … GROUP BY i`, for
the same with DISTINCT, for `GROUP BY 1` under a UNION and for WITH TIES, `int4ne` for `i NOT IN
(1,2)` and `int4eq`, not `int4ne`, for the list of nine. `varchar` is not needed for
`NULL::varchar(3)` or `ARRAY[NULL]::varchar(2)[]` and is for `NULL::text[]::varchar(3)[]`, as written. The writes that write no
row run, as §5.2 says. 29 statements were asked for it (e2).

**7. Mechanics.** Acceptance lines 1 to 8 pass on a clean clone; one file, 104 insertions, 63
deletions; line 9 is the fresh gate: commit 6eca36cf, base
b861262cd4e63591549b4ba2aeb9729cc7d20374 (the scaffold moved after C-2u's), every step EXIT=0, last line
`GATE EXIT=0`. A first run was cut off by a time limit of this session, with no failure, and run again.
The 42 new mutants, by reading: each pair fails on its mutant, but ORDER-KEY-REBOUND,
OPERAND-REBOUND-BETWEEN and HASHED-NOT-IN-UNSEEN, which the text ties to the tree or the record's
order, as the card says. None was run by this gate.

## Follow-ups

**C-2-SPEC-6-F1** (tier R; before C-5) stays open as its row has it: the record lacks the negators of
calls in a CHECK constraint, a generated column and an SQL body. §5.1 states the rule rightly.

**C-2-SPEC-6-F2** (tier P; text only; with C-2-SPEC-7, before C-5). Two sentences are incomplete.
- §1.1's exception for constants names a NULL and a failing one. A constant that decides folds too:
  `v(1) = 1 OR true`, `v(1) = 1 AND false`, `v(1) = 1 OR 1 = 1` evaluate `v` 0 times on 17.11, and
  the rule gives 1. The rework may take it in, which closes this half.
- §3.4, line 192: "a length-coercion node follows where the target has a typmod" reads against line
  195's one node for an array value of another element type. Line 195 is right; line 192 should
  except it.
