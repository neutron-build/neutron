Card: C-2d
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: claude-code review subagent, T3 delegated task (C-2d P gate, risk tier R, effort max), parent thread 45584af2-e651-490e-862c-3402320cffa3
Date: 2026-11-30
Gate-exit: GATE EXIT=0
Commit: 6869990e702e15b5bdbdb5be13881bd818a6d452
Mutants: NESTED-JOIN-RIGHT-DROPPED -> t_priv_record+t_priv_check, LEVEL-INPUTS-PER-JOIN -> t_bind_surface, ARRAY-COERCION-DROPPED -> t_priv_record+t_priv_check, SUBQUERY-OPERAND-UNCOERCED -> t_priv_record+t_priv_check, ARRAY-CAST-FUNCTION-DROPPED -> t_priv_record+t_priv_check, INTERVAL-MODIFIER-PRECISION -> t_bind_types, INTERVAL-FIELDS-OLD-BITS -> t_bind_types, INTERVAL-FULL-PRECISION-7FFF -> t_bind_types, SET-OPERATION-LOCK-AFTER-BODY -> t_bind_surface, ARRAY-ELEMENTS-SELECT-LIST -> t_bind_surface, ROW-UNQUOTED-A-FUNCTION -> t_bind_surface, Y1 ARM-LOCK-ALWAYS-LEFTMOST -> t_bind_surface+t_priv_check, Y3 TYPMOD-INT32-BOUND-U32 -> t_bind_types, Y4 FOR-EACH-QUERY-DML-JOINS-SKIPPED -> t_priv_record+t_priv_check, Y6 TYPMOD-COUNT-BEFORE-INT32 -> t_bind_types, gate's own G1 JOIN-SPLICE-AFTER -> t_bind_surface, G2 JOIN-SPLICE-LEFT-DROPPED -> t_priv_record+t_priv_check, G3 LEVEL-INPUTS-FIRST-JOIN -> t_bind_surface, G4 SET-LOCK-OUTER-FIRST -> t_bind_surface, G5 SET-LOCK-LAST-CLAUSE -> t_bind_surface, G6 SET-LOCK-NOT-THROUGH-PARENS -> t_bind_surface, G7 ANY-OPERAND-LEFT-TYPE -> t_priv_record+t_priv_check, G8 IN-SUBQUERY-UNCOERCED -> t_priv_record+t_priv_check, G9 SUBQUERY-OUTPUTS-STALE -> UNCAUGHT (C-2d-F2), G10 INTERVAL-FULL-RANGE-NOT-BARE -> t_bind_types, G11 INTERVAL-MASK-ANY -> t_bind_types, G12 ROW-CASE-SENSITIVE -> t_bind_surface, G13 ROW-QUOTED-TOO -> t_bind_surface, G14 LOCK-WORD-SWAPPED -> t_bind_surface, G15 ARRAY-CLAUSE-WHERE-ALWAYS -> t_bind_surface, verdict C-2c's nine and its X2/X5/X7 and verdict C-2b's rows 1-20 and G3-G5 re-applied on this tip -> all 35 caught
Followups: C-2d-F1, C-2d-F2, C-2d-F3, C-2-SPEC-3-F2, C-2-SPEC-3-F3

## Summary
The card's work is correct and complete as the card states it, and the
fresh-gate run is green (`GATE EXIT=0`).
- **C-2c-F1 is delivered.** A parenthesized join on the right of a join now
  keeps its ON condition, its USING comparisons and every read, call and
  lock under them, in SELECT and in UPDATE … FROM and DELETE … USING items.
  An ANY/ALL operand, an `IN (subquery)` operand and an array cast now carry
  the element cast PG17 applies, and its function is recorded. Verdict
  C-2c's N pairs, P2a and P2d, and the drafter's P3 and R pairs are denied
  here as PG 17.11 denies them. N5 and P3g are denied by §8 O-8's stricter
  record. The base's `check` passes each of them (the gate checked the base
  itself).
- **C-2c-F2 to C-2c-F5 are delivered**, each as 17.11 or the doc gives it.
- **Mutants.** All 15 card mutants die. Of the gate's 15, 14 die. The 35
  mutants of verdicts C-2c and C-2b, re-applied on this tip, all die.

**C-5 and C-6 stay blocked. The block on `privileges::check` is not lifted.**
The hunt found one more statement shape, of the same class, that PG 17.11
denies and this tip's `check` passes: an explicit cast to an array type with
a typmod, such as `ARRAY[v]::varchar(2)[]`. The element's length-coercion
function is never recorded. The fault is in card C-2a's `coerce::same_type`,
outside this card's Work, and the base has it too. It goes to follow-up
**C-2d-F1** (tier R), which takes over the block C-2c-F1 held. C-2c-F1's own
two gaps are closed.

Two findings are not privilege gaps:
- **C-2d-F2.** The coerced subquery operand leaves its query's `outputs` at
  the old type, against Work 2's own rule. No test sees this; the gate's
  mutant G9 survives.
- **C-2d-F3.** This is a pre-existing binder panic on client input: an
  aggregate in the ORDER BY of a top-level VALUES or set operation.

Nothing calls `check` yet, so merging opens no path, and the merge strictly
improves the record.

## Gate run
- **Extract.** Scaffold `fresh-gate.sh` and `git-env.sh`, extracted through
  the shallow `--no-local` clone of GATE-PROMPT step 1. Clone HEAD
  `9d937c43da9a357febd91cf38df2387f80fc11a5`; no `EXTRACT FAILED`. The
  sha256 of `fresh-gate.sh` is `40a5b232a5ac2c0cd1629ab6f7aa24396e1a6379d36db536a96a84ba35404899`.
- **Command.** Run as a background task and waited for, under
  `systemd-run --user --scope --quiet -p CPUWeight=10000 --`, with
  `CARGO_TARGET_DIR=~/.cache/nv3-target/gate-C-2d`. The commit was
  `6869990e702e15b5bdbdb5be13881bd818a6d452`.
- **`fresh-gate:` lines.**
  - `fresh-gate: commit 6869990e702e15b5bdbdb5be13881bd818a6d452`
  - `fresh-gate: base 9d937c43da9a357febd91cf38df2387f80fc11a5`
  - `fresh-gate: checks passed (5154 files hashed in 7.72 s)`
  - `fresh-gate: 2 file(s) matched through their eol conversion`
- **Steps.** test, clippy, fmt, deny (advisories, bans, licenses and sources
  ok), wasm32, core-paths-selftest and api-surface (`29 file(s) clean`) each
  `EXIT=0`. enforcement-tests `SKIPPED (no scripts/ or tools/ change)`.
- **Result.** stderr empty, exit 0. The literal last line is
  `GATE EXIT=0`. `$fg` was removed.
- **Host smoke.** The card has no `## Host smoke` section; no line of it
  starts a container. The gate's own PG 17.11 observations (below) went
  through nbench's `bin/nb-podman`, which wraps podman alone; there was no
  relay.

## Runner log, scope, base
- **Runner log** (`runlogs/C-2d.out`). It reported `pass: false` after 3
  attempts. In each attempt the only FAIL is Acceptance line 3; lines 1, 2
  and 4–9 pass, and line 10 is deferred.
- **This is TOOL-LISTLINE-1, confirmed.**
  - The rule is the scaffold's `tools/run_card.py:2099-2100`. A `cargo test`
    line with rc 0 whose output holds no `test result: ok. N passed` becomes
    "no tests ran: a cargo test acceptance command must run at least one
    test". That is the text the worker was given (attempt logs 2 and 3).
  - Line 3 captures each test's output into `$o` and only `grep -q`s it, so
    it prints nothing.
  - Re-run verbatim by the gate on a `git archive` extract of the tip: rc 0,
    0 bytes of output, each of the twelve tests run once.
- **Scope.**
  - `git diff nucleus/v3-scaffold...HEAD --stat` touches exactly the twelve
    files of Touch only (1264+/61−), with no protected path. `src/priv.rs`
    is not touched.
  - The branch is the base 9d937c43 (the scaffold tip, unmoved through the
    gate) plus b4162d87 and 6869990e. The tree is clean.
- **Work 0.**
  - `docs/C-2-binder.md` is draft 3: the date-normalised sha256 is
    `4551133d…dab4f4`.
  - `verdicts/C-2c.md` is on the scaffold (60f0c0bc).
  - All 15 Old/New pairs of Work 1–8 were checked mechanically at the tip:
    each New is in place and each Old gone. One pair is a single tuple inside
    a reformatted line; it is correct in place.
  - Only two test lines are removed: the R8 comment and the
    `("interval", "interval(2)")` tuple, both Limit 5's. Every floor is
    unchanged.
- **Acceptance**, re-run by the gate:
  - Lines 5–9 on a fresh `--no-local` clone of the branch: rc 0 each.
  - Lines 1, 2 and 4 are inside gate.sh's test, clippy and fmt steps.
  - The nucleus-sql suite passes on a fresh extract before and after the
    mutants: 13 `test result: ok` lines, rc 0, both times.

## The card as a card (faithfulness)
- **The verdict's text.** All 33 quoted lines of the card's Goal occur
  verbatim, line breaks joined, in `verdicts/C-2c.md` as the scaffold holds
  it (sha256 `d8a1a0a6…`, the card's). C-2c-F1 to F5 are stated faithfully.
- **The evidence.** Every file hash the Notes give matches the file on disk:
  the gate's `c2c.out` and `c2c2.out`, and the drafter's `c2d*.sql`,
  `c2d*.out`, `run.sh` and `probe-base.out`.
- **The base column.** The gate took N1–N9, NL1–NL4, P2a, P2d, P3e, R1, P3f,
  P3g, P2e, P4a, I1–I11, I27–I29, TOP1–TOP9, TOP15, AG1–AG3, ROW1 and ROW4
  on the base itself (a git-archive extract of 9d937c43). Each matches the
  card's "At the base" column.
- **Two extensions, both grounded in 17.11.**
  - D-6 refines the verdict's "the top query's first clause" to "the
    innermost parenthesized query's first, outward"; `c2d3.out` T4a/T4a2
    (TOP15, TOP16) show it.
  - T-2 adds the subquery and array-cast pairs.
- **Card errors, none affecting the work** (NITs below):
  - P2e's record cell;
  - mutant 7's predicted outcome;
  - mutant 12's Old indentation;
  - the claim that Acceptance line 3 avoids TOOL-LISTLINE-1;
  - Work 7's "RETURNING take[s] one". 17.11 refuses an aggregate in
    RETURNING, but doc §2.6's list omits RETURNING, so the card follows the
    doc. This is a spec item.

## Rulings (open points T-2 to T-10; the worker's ESCALATEs)
- **T-2: upheld.** The extra pairs are real gaps of C-2c-F1's class.
  - (a) PG 17.11 denies P3e and R1. The gate also saw 17.11 deny `NOT IN`,
    set-operation, VALUES and `> ANY … GROUP BY` subquery operands (A5, A6,
    A7, A28 in `pg/g2d.out`). The base passed each.
  - (b) P3f is denied on 17.11. P3g runs there and is denied here, which is
    §8 O-8's stricter record. (b) also makes P2a pass by a general rule:
    the gate's G7 shows the target is `args[1]`, and no function is named.
  - (c) N9ctl and J9lockU are observed (`c2d.out`).
  - Splitting them out would have left denied statements passing. The
    class reaches one step further than the card (C-2d-F1).
- **T-3: accepted.**
  - `FromItem::joins` is in binding order: a right input's joins come before
    the join that takes them, each once.
  - The item's root is the last join's `rte`, and `level_inputs` relies on
    that. G1 (splice after) and G3 (first join) both die on the new `placed`
    rows.
  - A consumer that needs the tree must walk `RteKind::Join { left, right }`,
    as the new docs say.
- **T-4: confirmed.**
  - `c2d3.out` shows the innermost clause first, and the mask checked before
    the precision. The crate agrees.
  - G4 dies on TOP15 and G5 on TOP7.
- **T-5, T-6, T-7: agreed.**
  - T-5: no value is checked; that is C-4's.
  - T-6: the check's order is the record's.
  - T-7: `c2d3.out` T7 and T7b.
- **T-8: correct as observed.** It is a spec item (C-2-SPEC-3-F2).
- **T-9: confirmed.** Mutant 8 dies only on the typmod assertion
  (`left: 425983, right: 458751`).
- **T-10: confirmed.** `G1N_ON_R1` plus `r1`'s fixture grants equal `g1n`'s
  in `c2d.sql`, `f1` not executable included.
- **Worker ESCALATE 1 (P2e's record cell): a drafting error, not an
  ESCALATE.**
  - The cell repeats the base's record, with the nested join dropped.
  - D-1 and §5.1 give `t` {}, `u` {a}, `tv` {i}, `int4eq`. The test pins
    that, 17.11 reads those columns in the nested ON, and the outcome on
    both sides is "runs".
  - The RESULT's "int84eq" is a typo; the row says `INT4EQ`.
- **Worker ESCALATE 2 (line 3).** This is TOOL-LISTLINE-1, a tooling NIT.
- **The worker's second commit, 6869990e: accepted.**
  - P2e and P4a now run under the revokes 17.11 observed them under
    (`c2c2.out`, `c2d.out`). Their outcome ("runs") is unchanged, and no row
    is weakened.
  - It is what kills G7 in `t_priv_check`.

## Code review (sweep over every changed function)
- **`bind_join`.**
  - The splice orders the joins as the left input's, then the right
    input's, then the join made. No `Join` changed shape, and no walk was
    edited.
  - Every walk sees the spliced joins: `push_set_roots`, both
    `for_each_expr`s, `compared_columns`, `for_each_query` and `dml_joins`.
    The probe shows it for SELECT, UPDATE … FROM and DELETE … USING items,
    FROM and expression subqueries, LEFT, RIGHT, FULL, CROSS, NATURAL and
    comma items (H1–H14).
- **`level_inputs`.**
  - It gives each input once, in FROM order, for left-deep, right-nested and
    mixed items, comma items, and a FROM subquery inside a nested join with
    OF (NL1–NL4, H8, H9, H14).
  - `lock_candidates` and `lock_subquery` follow it unchanged.
- **`refuse_set_operation_lock` and `lock_not_allowed`.**
  - The refusal reads the parse tree through parentheses, innermost query
    first, each list in order, and fires only over a set-operation body.
  - Card C-2c's Limit 7 shapes still bind (the Y1 rows, and
    `((SELECT a FROM t) FOR UPDATE)`).
  - `check_lock` is unchanged except for its doc.
- **`quantified`, `coerce_array_operand` and the `InSubquery` arm.**
  - The operand is coerced by `coerce::coerce` to `array_of(args[1])` or to
    `args[1]`. No function is named.
  - No cast is built where the types already match (P2e, P4a, P4b; G7 dies).
- **`coerce::method`.** It returns the element row's function under
  `ArrayElement`. An I/O or binary element row gives none (`ARRAY[i]::text[]`
  records nothing, as 17.11's CoerceViaIO checks nothing).
- **`custom_type`, `typmod_interval`, `is_interval_range`, `interval_fields`
  and the two constants.**
  - They are PG17's `intervaltypmodin` and `intervaltypmodout`, with the
    int32 reading still first (I15–I18) and the 14 masks exact.
  - Every other mask is refused: 0, 3, 32768, 65535 and the rest.
  - No pub signature changed.
- **`bind_array` and `check_function`.** As D-7 says. A quoted `"row"` and a
  qualified `pg_catalog.row` stay function names (G13 dies).
- **Crate rules.** There is no `unsafe`, and no new non-test `unwrap`,
  `expect` or `panic!`. No new pub item. The changed pub docs are the card's
  New blocks.
- **Defect (C-2d-F2).** `coerce_subquery_output` does not update the
  subquery's `BoundQuery::outputs`, although its doc says it follows.

## Security hunt
**Method.**
- **The crate.** A probe file (never committed) bound, recorded and checked
  252 statements through the committed double, each row isolated with
  `catch_unwind`. It ran on `git archive` extracts of the tip and the base
  (`~/.cache/nv3-review/gate-C-2d/probe/{tip,base}.out`).
- **PG 17.11.** Every outcome named below as 17.11's was observed by the
  gate in the pinned image (`postgres@sha256:2d2b8998…9e3`) through
  `bench/nbench/bin/nb-podman run --rm --network=none`, on a throwaway
  initdb with the §6 tables and roles (`pg/g2d.sql`, `g2d.out`,
  `g2d2.sql`, `g2d2.out`), unless the drafter's or C-2c gate's files are
  named.

**Closed by this card.** Each statement below passes the base's `check` and
is denied at this tip. The probe table compares the two outcomes for every
row.
- **(a) Right-nested joins.**
  - **Observed on 17.11** (C-2c gate `c2c.out`, drafter `c2d.out`):
    N1–N4 and N7–N9, denied on both. N5 is the doc's rule, which 17.11 runs
    by a merge join.
  - **Controls, denied at the base too**: NL1–NL4. With the new
    `level_inputs` the level's lock still covers each nested input once,
    and OF names them, as on 17.11.
  - **Variants checked on the crate only**, recorded as §5.1's rules give:
    - H3, as `r2` with UPDATE on `t`: a lock inside a nested join's ON within
      an UPDATE … FROM item. The base passes it; this tip denies it on `pt`.
    - H1, H2, H7, H12: a nested join inside FROM, EXISTS and scalar
      subqueries, and comma items.
    - H5, H6, H11: NATURAL, LEFT/FULL and RIGHT/CROSS inside a nested join.
- **(b) ANY/ALL and IN operands.**
  - **Observed on 17.11:**
    - P2a and P2d (C-2c gate `c2c2.out`).
    - P3c, P3e, P3f and P3h (drafter `c2d.out`).
    - R1, R3, R5 and R6 (drafter `c2d2.out`).
    - The gate's A5, A6, A7 and A28: `NOT IN`, set-operation, VALUES and
      `> ANY … GROUP BY` subquery operands.
    - A10–A12: common array types (CASE, COALESCE, UNION of `ARRAY[i]` and
      `ARRAY[n]`).

    17.11 denies each with `numeric(integer)` revoked (`pg/g2d.out`).
  - **Variants checked on the crate only:** A1–A4 (the select list, HAVING,
    ORDER BY, `<> ALL`), A8, A9, A26, A29 and A30 (LIMIT, parenthesized,
    FROM-subquery, DISTINCT and ORDER BY subquery operands), A17 (an explicit
    `::numeric[]` operand), A20 and A21 (UPDATE's WHERE), and A31 (a nested ON
    within an UPDATE … FROM item).
  - P3g is §8 O-8's kind: 17.11 runs it, and this tip denies it.
  - Controls, denied on both sides: the left operand's cast, IN lists,
    scalar subqueries, NULLIF, GREATEST, IS DISTINCT FROM, simple CASE and
    assignments (P2b, P2c, P3d, R2, A19, A22–A25, A32, A34–A37).

**Checked and recorded as §5.1 says** (C1–C60): subqueries in ORDER BY,
LIMIT, OFFSET, GROUP BY, HAVING, a CASE operand, NULLIF, GREATEST,
COALESCE, ARRAY, INSERT VALUES and SELECT, ON CONFLICT … WHERE, each DML's
RETURNING and UPDATE's SET. Also VALUES statements and VALUES in FROM,
EXISTS select lists, correlated subqueries, and locks inside ANY, IN and
scalar subqueries.

**Refused (fail closed):** DISTINCT ON, FILTER, ORDER BY in an aggregate,
whole-row references, `count(pt.*)`, windows, `TABLE`, `ARRAY(subquery)`,
column alias lists, COLLATE, EXTRACT, subscripts, `= ANY ('{…}')` and
`= ANY ($1)`. `numeric >= integer` is 42883 because the fixture lacks
`numeric >= numeric`.

**Found (C-2d-F1).** PG 17.11 denies each of these, and this tip's `check`
passes it (so does the base's):
- **The shape.** An explicit cast to an array type with a typmod.
  - PG17 coerces the typmod per element through an `ArrayCoerceExpr` whose
    element expression is the element type's length-coercion call
    (`coerce_type_typmod`, `find_typmod_coercion_function`). It checks
    EXECUTE on that function, for a column or a folded constant alike.
  - Here, `same_type` finds no same-type `pg_cast` row for the array type
    and only sets the typmod. So no node is built (against §3.4's "a value
    of the target type with another typmod gets a length-coercion node"),
    and §5.1's record misses the function.
- **As `r2`, with EXECUTE on `varchar(character varying, integer, boolean)`
  revoked from PUBLIC.** Each of these gives `permission denied for function
  varchar` on 17.11, and here it binds with no function recorded and the
  check passes:
  - `SELECT ARRAY[v]::varchar(2)[] FROM tv`
  - `SELECT CAST(ARRAY[v] AS varchar(2)[]) FROM tv`
  - `SELECT 1 FROM tv WHERE ARRAY[v]::varchar(2)[] IS NOT NULL`
  - `SELECT ARRAY['abc']::varchar(2)[]`
  - `SELECT '{abc}'::varchar(2)[]`
- **The same with the other length functions revoked:**
  - `numeric(numeric, integer)`: `SELECT ARRAY[n]::numeric(3,1)[] FROM tv`
    → `permission denied for function numeric`.
  - `interval(interval, integer)`:
    `SELECT ARRAY['1 day 01:02:03.456'::interval]::interval(1)[]` →
    `permission denied for function interval`.
  - `timestamp(timestamp without time zone, integer)`: 17.11 denies
    `ARRAY[ts]::timestamp(0)[]` on a `timestamp(3)` column outside §6.
- **Controls, the same on both sides:**
  - Each scalar form is denied: `v::varchar(2)`, `n::numeric(3,1)`,
    `iv::interval(1)`.
  - `SELECT ARRAY[v]::varchar(3)[] FROM tv` runs: the typmod is the same.
- **§8 O-8.** 17.11 runs `SELECT 1 FROM (SELECT ARRAY[v]::varchar(2)[] FROM
  tv) s`, because it drops the output, where §5.1 would deny it, as with P3g.

**Found, not privilege.**
- **C-2d-F2.** The probe shows `subquery.outputs` and the body's outputs
  `numeric`, but `subquery.query.outputs` `integer`, for P3e, R1, A5–A9,
  A26, A28–A30 and A39.
- **C-2d-F3: binder panics at this tip.** Each of these hits "index out of
  bounds: the len is 0 but the index is 0" at `bind/expr.rs:1120`:
  - `VALUES (1) ORDER BY count(*)`
  - `(VALUES (1)) ORDER BY count(*)`
  - `VALUES (1) ORDER BY ARRAY[count(*)]`
  - `VALUES (1) ORDER BY 1 + count(*)`
  - `SELECT 1 UNION SELECT 2 ORDER BY count(*)`
  - `VALUES (1) UNION VALUES (2) ORDER BY count(*)`

  At the base `VALUES (ARRAY[count(*)])` panicked too; this card fixed that
  one.
- **RETURNING aggregates** (spec item). `INSERT … RETURNING count(*)` and the
  UPDATE and DELETE forms bind here. 17.11 gives 42803 `aggregate functions
  are not allowed in RETURNING`.

## Mutation evidence
**Method.**
- **The runner.** The gate's own, `~/.cache/nv3-review/gate-C-2d/scripts/`,
  modelled on gate C-2c's. Each row gets a fresh
  `git archive 6869990e nucleus/v2 nucleus/v3` extract with new mtimes.
- **Applying a row.** Each anchor must occur exactly once (every anchor of
  the 65 rows did). A copy of the pristine target is made with nucleus-sql's
  artifacts deleted, only the named test binaries are run with
  `--no-fail-fast`, and 6 rows run at once.
- **Trust.** A row counts only when cargo compiled nucleus-sql from that
  row's extract. Every row did (`trusted=True`), and none failed to build.
- **The worker's tree.** It was never touched, the extracts are deleted,
  and `git diff` on the branch is clean.
- **Row 12.** It was applied at the file's indentation (NIT).

| # | Mutant | Result | First failure |
|---|---|---|---|
| 1 | NESTED-JOIN-RIGHT-DROPPED | caught | `t_priv_check` "8 pair(s) differ" (N1: expected Denied pt, found Ok); `t_priv_record` "13 record(s) differ" |
| 2 | LEVEL-INPUTS-PER-JOIN | caught | `t_bind_surface` placed: `[t, pt, u, pt]` vs `[t, u, pt]` |
| 3 | ARRAY-COERCION-DROPPED | caught | `t_priv_check` 7 pairs, `t_priv_record` 7 records (P2a: found Ok) |
| 4 | SUBQUERY-OPERAND-UNCOERCED | caught | `t_priv_check` 2 pairs, `t_priv_record` 2 records (P3e, R1) |
| 5 | ARRAY-CAST-FUNCTION-DROPPED | caught | `t_priv_check` 9 pairs, `t_priv_record` 9 records |
| 6 | INTERVAL-MODIFIER-PRECISION | caught | `t_bind_types`: `interval(2)` vs `interval month` |
| 7 | INTERVAL-FIELDS-OLD-BITS | caught | `t_bind_types`: `"interval"(3)` binds (22023 expected) |
| 8 | INTERVAL-FULL-PRECISION-7FFF | caught | `t_bind_types`: `left: 425983, right: 458751` |
| 9 | SET-OPERATION-LOCK-AFTER-BODY | caught | `t_bind_surface` TOP1: `FOR SHARE …` vs `FOR UPDATE …` |
| 10 | ARRAY-ELEMENTS-SELECT-LIST | caught | `t_bind_surface` AG1 binds (42803 expected) |
| 11 | ROW-UNQUOTED-A-FUNCTION | caught | `t_bind_surface` ROW1: 42883 vs 0A000 |
| 12 | Y1 ARM-LOCK-ALWAYS-LEFTMOST | caught | `t_bind_surface` `(SELECT a FROM t FOR UPDATE)` → LockNotAllowed; `t_priv_check` 2 pairs |
| 13 | Y3 TYPMOD-INT32-BOUND-U32 | caught | `t_bind_types` I15 binds (22003 expected) |
| 14 | Y4 FOR-EACH-QUERY-DML-JOINS-SKIPPED | caught | `t_priv_check` 2 pairs, `t_priv_record` 2 records |
| 15 | Y6 TYPMOD-COUNT-BEFORE-INT32 | caught | `t_bind_types` I3 → 22023 `invalid type modifier` |
| G1 | JOIN-SPLICE-AFTER (right joins after the join) | caught | `t_bind_surface` placed: `[u, pt]` vs `[t, u, pt]` |
| G2 | JOIN-SPLICE-LEFT-DROPPED | caught | `t_priv_check` N6 found Ok; `t_priv_record` 3 records |
| G3 | LEVEL-INPUTS-FIRST-JOIN | caught | `t_bind_surface` placed: `[u, pt]` vs `[t, u, pt]` |
| G4 | SET-LOCK-OUTER-FIRST | caught | `t_bind_surface` TOP15: `FOR UPDATE …` vs `FOR SHARE …` |
| G5 | SET-LOCK-LAST-CLAUSE | caught | `t_bind_surface` TOP7: `FOR UPDATE …` vs `FOR SHARE …` |
| G6 | SET-LOCK-NOT-THROUGH-PARENS | caught | `t_bind_surface` TOP8: 42703 vs 0A000 |
| G7 | ANY-OPERAND-LEFT-TYPE (`args[0]`) | caught | `t_priv_check` P4a: Denied int8 (the commit-2 revoke); `t_priv_record` P4a |
| G8 | IN-SUBQUERY-UNCOERCED (IN arm alone) | caught | `t_priv_check` R1, `t_priv_record` R1 |
| G9 | SUBQUERY-OUTPUTS-STALE | **UNCAUGHT** | all 11 test binaries pass (C-2d-F2) |
| G10 | INTERVAL-FULL-RANGE-NOT-BARE | caught | `t_bind_types`: `left: 2147483647, right: -1` (I5's typmod) |
| G11 | INTERVAL-MASK-ANY | caught | `t_bind_types` `"interval"(3)` binds |
| G12 | ROW-CASE-SENSITIVE | caught | `t_bind_surface` ROW1: 42883 vs 0A000 |
| G13 | ROW-QUOTED-TOO | caught | `t_bind_surface` ROW3: 0A000 vs 42883 |
| G14 | LOCK-WORD-SWAPPED | caught | `t_bind_surface` `SELECT a FROM t UNION SELECT a FROM u FOR UPDATE` |
| G15 | ARRAY-CLAUSE-WHERE-ALWAYS | caught | `t_bind_surface` AG2: `in WHERE` vs `in JOIN conditions` |

**Re-applied on this tip, as the card asks**, using gate C-2c's own row
definitions, unchanged (all anchors found once). Every row is caught:
- **Verdict C-2c's nine card mutants.** TYPMOD-MODIFIER-WRAPS,
  TYPMOD-COUNT-NOT-ALLOWED, X2 HAVING-AFTER-AGGREGATES,
  UPSERT-TARGET-UNNAMED, ARM-LOCK-BOUND, ARRAY-OPERAND-DROPPED,
  DML-FROM-JOIN-ON-DROPPED, G1 ON-READS-UNRECORDED and G2
  GROUP-HAVING-ORDER-UNRECORDED.
- **Its own X2, X5 and X7.**
- **Verdict C-2b's rows 1–20 and G3–G5.** Each fails at least one of
  `t_priv_record`, `t_priv_check`, `t_bind_reuse` or `t_bind_names`, as at
  C-2c.

## NITs
- **NIT (tooling).** Acceptance line 3 still trips TOOL-LISTLINE-1, since
  its output is captured and `grep -q`'d. The card's "What the lines check"
  says this was avoided. It is the same NIT as verdict C-2c's. Fix the line
  template (`grep` without `-q`, or print the result line), or exempt the
  form in the runner.
- **NIT (card).** Work 2's P2e "Record after this work" cell repeats the
  base's record; the worker pinned the rule's record (above).
- **NIT (card).** Mutant row 7 predicts `interval` and `interval(3)` on the
  mutant. The old bits also make the masks themselves invalid, since
  `is_interval_range` reads `interval_fields`, so the rows give 22023. It
  is still caught.
- **NIT (card).** Mutant row 12's Old block is indented four spaces deeper
  than the file, as were verdict C-2c's NITs for its rows 3 and 8.
- **NIT (code).** `coerce_array_operand` and `coerce_subquery_output` index
  `resolved.args[1]`. Safe under the catalog's arity-2 contract, but
  `.get(1)` with the unreachable-form error would keep the no-panic rule
  structural.
- **NIT (card).** Work 7's "A select list, HAVING, ORDER BY and RETURNING
  take one" is wrong for RETURNING on 17.11. It follows doc §2.6's list
  (C-2-SPEC-3-F2).

## Follow-ups
- **C-2d-F1 (binder, security, risk tier R; takes over the block on
  `privileges::check`: must merge before C-5's EXECUTE and C-6's reuse call
  it).**
  - **The fault.** An explicit cast or typed constant whose target is an
    array type with another typmod drops the element's length coercion. The
    same applies to an assignment to a typmod'd array column, once a
    fixture has one.
  - **The fix.**
    - Wherever `coerce::same_type` meets an array target with another
      typmod, build the length coercion as a node: e.g.
      `CastMethod::ArrayElement` over the element's length coercion,
      carrying the function of the element type's same-type `pg_cast` row,
      the target typmod and the explicit flag.
    - Rule g then records it.
  - **Pairs for `t_priv_check`, with records in `t_priv_record`** (gate
    `pg/g2d.out`, `g2d2.out`):
    - The "Found (C-2d-F1)" statements above, as `r2` with EXECUTE on
      `varchar(character varying, integer, boolean)`,
      `numeric(numeric, integer)` or `interval(interval, integer)` revoked.
    - The controls `SELECT ARRAY[v]::varchar(3)[] FROM tv` (runs) and the
      scalar forms (denied).
    - A §8 O-8 row: `SELECT 1 FROM (SELECT ARRAY[v]::varchar(2)[] FROM tv) s`.
  - **A `t_bind_types` row** for the node's function, typmod and flag.
  - **A mutant, ARRAY-LENGTH-COERCION-DROPPED.**
  - **The doc** (§3.4, §5.1) goes to C-2-SPEC-3-F3.
- **C-2d-F2 (binder, small; this card's Work 2 and D-3; may ride with
  C-2d-F1; must merge before a card reads an expression subquery's
  `BoundQuery::outputs`, C-3 at the latest).**
  - **The fault.** `coerce_subquery_output` updates the `Subquery`'s outputs
    and the body's, through `coerce_set_outputs`, but not the subquery's own
    `BoundQuery::outputs`. That keeps the old type: integer against numeric
    for P3e and R1, and numeric(5,2) against numeric for
    `i = ANY (SELECT n FROM tv)`.
  - Work 2 ("the output's type follows, in the query's outputs and in the
    subquery's") and the function's doc say otherwise.
  - **The test gap.** No test reads these types, and mutant G9 (the
    `subquery.outputs` update deleted) survives every test binary.
  - **The fix.** Set the query's outputs too. Add rows asserting the three
    output lists of a coerced operand: an array-free `ANY`, `IN`, a
    set-operation and a VALUES operand. G9 must die.
- **C-2d-F3 (binder robustness; pre-existing, card C-2a's code; not a
  privilege gap; must merge before the binder serves client statements,
  C-5).**
  - **The fault.** An aggregate in the ORDER BY of a body that is not one
    SELECT panics the binder at the statement's top. `bind_output_order`
    binds the expression in `Clause::OrderBy`, which admits an aggregate.
    `bind/expr.rs:1120` then indexes `self.levels[level]` with no level.
  - **The statements.** The six in "Found, not privilege" above.
  - **Inside a subquery** the same shapes bind instead, the aggregate
    charged to the enclosing level: `SELECT * FROM (VALUES (1) ORDER BY
    count(*)) s` and `SELECT 1 WHERE 1 IN (VALUES (1) ORDER BY count(*))`.
  - **17.11** (`pg/g2d2.out`):
    - The set-operation forms give 0A000 `invalid UNION/INTERSECT/EXCEPT
      ORDER BY clause`, DETAIL `Only result column names can be used, not
      expressions or functions.`, HINT `Add the expression/function to
      every SELECT, or move the UNION into a FROM clause.`
    - The VALUES forms fail only at execution, with XX000 `Aggref found in
      non-Agg plan node`. The doc must name their outcome (C-2-SPEC-3-F2).
  - **The rule.** The binder must return an error and never panic. Add the
    rows, and a mutant that removes the guard.
- **C-2-SPEC-3-F2 (existing; add).**
  - A quoted interval's modifiers and typmods, and the reach of T-8.
  - The set operation's own clause first, innermost query outward (TOP1–TOP16).
  - `ROW(…)` refused by name.
  - Aggregates in RETURNING: 17.11 gives 42803 `aggregate functions are not
    allowed in RETURNING` for `INSERT … RETURNING count(*)` and the UPDATE
    and DELETE forms. §2.6's list omits RETURNING, and the crate binds them.
  - C-2d-F3's outcomes.
- **C-2-SPEC-3-F3 (existing; add).**
  - §5.2 pairs for this card's N, P and R statements.
  - §3.4 and §5.1: an array type's typmod is coerced per element by the
    element's length coercion, whose function is recorded (C-2d-F1).
  - Beside §8 O-8: N5, P3g, and
    `SELECT 1 FROM (SELECT ARRAY[v]::varchar(2)[] FROM tv) s`.

## Delivery
- **C-2c-F1:** delivered.
  - Item 1 holds: `bind_join` keeps the right input's joins, and every walk
    it names sees them.
  - Item 2 holds: `quantified` coerces the operand. It is extended to
    subquery operands and array casts (T-2).
  - Items 3 and 4 are in. N1–N4 and N7–N9 are pairs as `g1n` (`r1` plus
    five GRANTs) and as `r3`. `n = ANY (ARRAY[i])` and
    `n = ANY (ARRAY[1, 2])` are pairs as `r2` with `numeric(int4)` revoked.
    NESTED-JOIN-RIGHT-DROPPED and ARRAY-COERCION-DROPPED die.
  - Its block passes to C-2d-F1.
- **C-2c-F2:** delivered. A quoted interval follows `intervaltypmodin`: 14
  masks, typmods `(range << 16) | p`, and the full precision 0xFFFF.
  `pg_catalog.interval(2)` is `interval month`.
- **C-2c-F3:** delivered. TOP1 and TOP2 match 17.11, and so do TOP3–TOP16.
- **C-2c-F4:** delivered. AG1–AG3 give 42803 as on 17.11. ROW1 and ROW4
  give §4's 0A000, the doc's refusal of a form 17.11 runs. ROW3 and ROW5
  stay 42883, as on 17.11.
- **C-2c-F5:** delivered.
  - Y1, Y3, Y4 and Y6 now die on this card's rows. For Y3 and Y6 the table
    stops first at I15 or I3. The gate also ran the Y rows alone under
    mutants 13 and 15: Y3, Y6a and Y6b each give 22023 where 22003 is
    pinned, so each row kills its mutant by itself.
  - `(SELECT a FROM t) UNION (SELECT a FROM u FOR SHARE)` is pinned.
- **C-5 / C-6: still blocked.** No card may call `privileges::check` until
  C-2d-F1 merges.
