Card: C-2i
Class: core
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: claude-code review subagent session a87deb49-1913-4148-b3c0-73c7ed0133d2, T3 delegated task (C-2i P gate, risk tier R, effort high), parent thread 45584af2-e651-490e-862c-3402320cffa3
Date: 2026-11-30
Gate-exit: GATE EXIT=0
Commit: 821139840ff48532ddfb1bcd0da5c4cddbc79fb9
Mutants: 01-INSERT-SOURCE-LEAF-COERCED -> t_priv_check, 02-INSERT-SOURCE-EVERY-LEAF -> t_priv_record, 03-ARRAY-ASSIGNMENT-NULL-SHORTCUT -> t_priv_check, 05-REFUSAL-IN-AGGREGATE-LEAKS -> t_bind_surface, 07-BARE-OUTPUT-COLUMN-IGNORED -> t_bind_surface, 09-OUTPUT-REF-NO-LEVEL -> t_bind_surface, 10-PAREN-NUMBER-POSITION-IGNORED -> t_bind_surface, 11-ROW-PATH-TARGET-READABLE -> t_bind_surface, 12-RETURNING-TARGET-HIDDEN -> t_bind_surface, 14-AGG-ARGS-BOUND-TWICE -> t_bind_cost_counts, 15-AGG-LEVEL-OUTERMOST -> t_bind_surface, OWN-X1-NESTED-WALK-NO-SUBQUERIES -> t_bind_surface, OWN-X2-PLACED-HERE-IGNORED -> t_bind_surface
Followups: C-2i-F1, C-2i-F2, C-2i-F3

## Summary
C-2f-F1, F2, F3, F4 and F5 are delivered, and the fresh-gate run is green.
`check` now denies every W and V statement that 17.11 denies, plus 14 more
INSERT/UPDATE shapes this gate tried. The aggregate's arguments are bound
once: the towers grow linearly, and the cost test bounds them by counts.

**C-2f-T7 is not delivered as D-6 states it, and it regresses.**
`aggregate_level` (`src/bind/expr.rs`) counts only the `Head::Column` nodes
outside subqueries. A column of the written level or an outer level, read
inside a subquery of the arguments, no longer places the aggregate. PG17's
`check_agg_arguments` walks into subqueries and counts those references.
Card D-6 says the same ("`find_minimum_var_level` over the levels a subquery
of the arguments opens"; only the subquery's *own* columns are excluded).
Three statements that 17.11 refuses with 42803, and that the base refused,
now bind (see R1). The aggregate is placed one level too deep, so the result
is wrong, not just the error. That is a binder-correctness defect this card
introduced, so the verdict is REWORK. The fix is narrow; everything else can
stay.

## Gate run
- Extracted through the `--no-local` shallow clone; scaffold
  `f24cbe274e5dc8b739b39e11fb833635b7c03c36`. No EXTRACT FAILED.
- `systemd-run --user --scope --quiet -p CPUWeight=10000 -- env … CARGO_BUILD_JOBS=4 bash fresh-gate.sh 821139840ff48532ddfb1bcd0da5c4cddbc79fb9`:
  - `fresh-gate: commit 821139840ff48532ddfb1bcd0da5c4cddbc79fb9`
  - `fresh-gate: base f24cbe274e5dc8b739b39e11fb833635b7c03c36`
  - `fresh-gate: checks passed (5178 files hashed in 7.00 s)`
  - `fresh-gate: 2 file(s) matched through their eol conversion`
  - last line: `GATE EXIT=0`. stderr empty, rc 0. No known-load rows.
- The run covers every C-2h row (`t_priv_record`, `t_priv_check` and the
  closure rows): no C-2h regression.
- Host smoke: the card has no `## Host smoke` section.
- Interim Acceptance rule: no Acceptance line captures `cargo test`'s
  stdout. All of them use exit codes, so none is weak.
- Scope: the 9 changed files are all in Touch only, and no protected path is
  touched.

## Rework
- **R1 (C-2f-T7, D-6). An outer reference inside a subquery of the arguments
  must place the aggregate.** These were run on PG 17.11 (`g2i.sql`, sha256
  8316075f…, giving `g2i.out` 1065bb69…, the same image and `run.sh`
  13d6d0a9…, through `nb-podman run --rm --network=none --user postgres`,
  one container, none left). The tip and base results come from the probe
  (`probe-ptip.tsv` 11605b4c…, `probe-base.tsv` bf16d0a8…):

  | Row | 17.11 | base | tip |
  |---|---|---|---|
  | P1 `SELECT t.b, (SELECT count((SELECT t.a)) FROM u) FROM t` | 42803 `t.b` | 42803 | **binds** |
  | P2 `SELECT t.b, (SELECT count((SELECT t.a FROM u u2 LIMIT 1)) FROM u) FROM t` | 42803 | 42803 | **binds** |
  | P3 `SELECT t.b, (SELECT count(EXISTS (SELECT 1 WHERE t.a = 1)) FROM u) FROM t` | 42803 | 42803 | **binds** |
  | P4 `SELECT t.b, (SELECT count(u.a + (SELECT t.a)) FROM u) FROM t` | runs | 42803 | binds |
  | Z01 `… count(t.a + u.a) …` | runs | 42803 | binds |

  The fix:
  - In `aggregate_level`, also count every column reference inside the
    arguments' subqueries whose `var_level` is at or outside `written`,
    iteratively (for example with `push_query_roots`).
  - Skip the columns of a deeper level: they are the subquery's own (C-2f
    D-11).
  - Add rows P1–P3 (42803) and P4 (binds) to `t_bind_surface`.
  - Correct the doc comments of `aggregate_level` and `holds_aggregate`.
    They say PG reads "the arguments' top-level Vars (`pull_var_clause`)",
    and that is false for `check_agg_arguments`.

## Mutation evidence
- Fresh `git archive` extract per mutant, with `nucleus/v2` beside it.
- Each mutant built against a copy of the pristine target with nucleus-sql's
  artifacts deleted, and run on `priv_record`, `priv_check`, `bind_surface`
  and `bind_names`, 2 at a time.
- Pristine pass: all four ok.
- Every extract was removed afterwards; nothing was committed.

The sample: 11 of the card's 15 mutants, covering every follow-up, plus two
of the gate's own. **All 13 were caught**:
- 01 → t_priv_check W01 (`expected Denied varchar, found Ok`), and t_priv_record.
- 02 → t_priv_record W01's record (the subquery leaf replaced).
- 03 → t_priv_check Z1, Z2 and t_priv_record Z1.
- 05 → `VALUES (1) ORDER BY count(count(*))` (0A000 instead of 42803).
- 07 → Z3 `SELECT 1 AS a UNION SELECT 2 ORDER BY (a)` (SetOperationOrderBy).
- 09 → X07.
- 10 → X04.
- 11 → X01.
- 12 → X02 (MissingFromEntry).
- 14 → t_bind_cost_counts (depth 8: 1023 entries, more than 18), and t_priv_record G01.
- 15 → Z01 (Ungrouped t.b).
- OWN-X1 (the nested walk skips subqueries) → `SELECT (SELECT count((SELECT max(tv.i) FROM u))) FROM tv`.
- OWN-X2 (`placed_here` ignored) → X07.

Not run: 04, 06, 08, 13. Their definitions were checked against the tip
only for 04 and 08 (from C-2f's `mutants*.py`).

No mutant exposes R1. A mutant that adds the subquery walk to
`aggregate_level` would be killed by nothing at the tip, because no row
covers the case.

## Focus checks
- **F1 (security).** At the tip, `check` denies everything 17.11 denies:
  - W01, W02, W05, W07, W08, W12, W13, W14, V01 and V02, as `r2` with
    `varchar` and `numeric` revoked.
  - The gate's own hunt rows that 17.11 denies: H01–H05, H08–H12, H14, H16,
    H17 and H19 (DISTINCT, GROUP BY, UNION, INTERSECT, EXCEPT, a nested set
    operation, a parenthesized source, two columns, `VALUES … UNION ALL
    VALUES`, an array target, an unknown NULL beside a `varchar(3)` arm,
    `NULL::varchar(5)`).
  - Rows that 17.11 runs and the tip also passes: W03, W04, W09, W11, H07
    and H20.
  - W06 is denied by design (T-1).
  - H06 (UPDATE … FROM) and H15 are denied where 17.11 runs them: stricter,
    see F3.
- **F4.** Each tower is linear at the tip (count wrapper, depth 1/2/4/6/8:
  3/4/6/8/10 entries; the base gave 4/8/32/128/512). DISTINCT, HAVING and
  two-aggregate wrappers are linear too.
  - Depth (12, 64) is 574 bytes and binds inside the test.
  - The cost test reads no clock (grep of Acceptance line 6).
  - **Another doubled binding was found, which predates this card:** a GROUP
    BY by position rebinds its select item, so the range table doubles per
    level at base and tip alike: `(SELECT {} FROM u GROUP BY 1 LIMIT 1)`
    gives 4/8/32/128/512 entries at depth 1/2/4/6/8, from a statement of
    about 320 bytes at depth 8. That is C-2i-F2.
- **T7.** R1. N2 `count(t.a + max(u.a))` is now 42803, as on 17.11 (the base
  bound it). N1, a stricter divergence that predates this card, is C-2i-F1.
- **F3, F5.** X04, X05, X07, K08, K27, `-(1)`, `- -1`,
  `(99999999999999999999)`, `(1.5)` and `UNION … ORDER BY (1)` come out as
  Work says.
  - `INSERT … VALUES (a)`, `(b)` and `((SELECT a))` give 42703 with the DETAIL.
  - RETURNING `t.a` binds on the row path, the LIMIT path and the SELECT path.

## Notes
- NIT: `bind_insert` pops RETURNING's names with `self.levels[level]`, an
  index. The level exists there, but `get_mut` would keep to Limit 2's
  letter.
- NIT: `aggregate_level` also walks into a nested aggregate's arguments,
  which PG does not. This only matters together with C-2i-F1.

## Follow-ups
- **C-2i-F1 (nested-aggregate rule; this divergence predates the card).**
  - The rule: PG17 refuses nesting only when the inner aggregate's level is
    at or inside the outer one's (`agglevel = Min(min_varlevel,
    min_agglevel)`; nested iff equal).
  - The tip's `holds_aggregate(.., Some(level), true)` refuses any inner
    aggregate at or *outside* the level instead, and `aggregate_level`
    counts the inner aggregate's own argument columns.
  - The effect: N1 `SELECT (SELECT sum(u.a + count(t.a)) FROM u) FROM t`
    runs on 17.11 (sum = 2), and the tip and base both give 42803.
  - This is stricter, not a security problem. It can be folded into R1's
    rework if the orchestrator wishes.
- **C-2i-F2 (DoS, the same class as C-2f-F4; this predates the card).**
  - The cause: GROUP BY with a position or output name binds the select
    item's expression again (`query.rs`, `Some(target) =>
    self.bind_expr(target, Clause::GroupBy)`), so a tower of
    `(SELECT … GROUP BY 1)` doubles the range table and the record at each
    level.
  - The fix: reuse the bound select item instead of rebinding it, and add a
    count-based tower test.
  - It must close before any network-facing caller, as C-2f-F4 had to.
- **C-2i-F3 (stricter than 17.11; this predates the card).**
  - The statements: `INSERT INTO tv(v) SELECT NULL FROM tv LIMIT 1` (an
    unknown NULL; 17.11 coerces the unknown constant directly, without the
    length function) and `UPDATE tv SET v = s.x FROM (SELECT NULL::varchar
    AS x) s` (pulled up and folded) both run on 17.11 and are denied
    `varchar` here.
  - Being stricter is safe. Record them as rows of §8 O-8's kind, or make
    the unknown constant exact.
