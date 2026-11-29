Card: C-2a
Class: core
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-5 (high)
Gate-session: claude-code review subagent, T3 delegated task 47bcc467-82ba-49ae-9bb9-572960cc88dd ("Gate C-2a (tier F, Opus)"), parent thread 45584af2-e651-490e-862c-3402320cffa3
Date: 2026-11-29
Gate-exit: GATE EXIT=0
Commit: 7e67114c1c608b2fd999347a4dffac322d75efd0
Mutants: FOLD-NON-ASCII -> t_bind_names, OUTER-LEVEL-FIRST -> t_bind_names, USING-AMBIGUOUS -> t_bind_names, ORDER-BY-INPUT-FIRST -> t_bind_names, GROUP-BY-OUTPUT-FIRST -> t_bind_names, PATH-KEEPS-NO-USAGE -> t_bind_names, AGG-LEVEL-WRITTEN -> t_bind_names, LITERAL-SKIPS-INT8 -> t_bind_types, UNKNOWN-AT-RUN -> t_bind_types, PARAM-DEFAULT-TEXT -> t_bind_types, IO-CAST-IMPLICIT -> t_bind_types, ASSIGN-AS-IMPLICIT -> t_bind_types, BOOL-CONTEXT-EXPLICIT -> t_bind_types, NO-UNKNOWN-EXACT -> t_bind_resolve, NO-PREFERRED-STEP -> t_bind_resolve, NO-STRING-BIAS -> t_bind_resolve, LOOSE-CAST-STEP -> t_bind_resolve, ANY-NOT-ADMITTED -> t_bind_resolve, POLY-NOT-DROPPED -> t_bind_resolve, COMMON-FIRST-WINS -> t_bind_common, CASE-ELSE-LAST -> t_bind_common, SILENT-ACCEPT -> t_bind_surface, INPUT-TYPMOD -> t_bind_types, LENGTH-NODE-DROPPED -> t_bind_types, LENGTH-EXPLICIT-LOST -> t_bind_types, STAGED-AS-SYNTAX -> t_bind_surface, OPERATOR-BOUND-OFF -> t_bind_limits, DEPTH-COUNTS-TOTAL (comma reset only) -> t_bind_limits (the derived two-item 6,000 `+` case), DEPTH-COUNTS-TOTAL (every token counted) -> t_bind_limits, DEPTH-ADDS-AT-ENTRY -> t_bind_limits, BRACKETS-UNCOUNTED -> t_bind_limits, WORDS-ANDOR-ONLY -> t_bind_limits, GROUPS-SUMMED -> t_bind_limits, CASE-NOT-SPLIT -> t_bind_limits, NEST-LIMIT-RAISED -> t_bind_limits, STRICT-DIALECT-OFF -> t_bind_limits, SPINE-RECURSIVE -> t_bind_limits (stack overflow), OR-NOT-FLATTENED -> t_bind_limits, PARSE-DIALECT-GENERIC -> t_parse_dialect_is_postgres, FIXTURE-POLY-ROWS-ABSENT -> t_bind_resolve, own RIGHT-MERGED-LEFT -> t_bind_names, own IO-FROM-STRING-ASSIGN -> t_bind_types, own AND-LEFT-UNCOERCED -> t_bind_types, own USING-COPY-INVERTED -> t_bind_names (all caught)
Followups: C-2a-F1, C-2a-F2

## Gate run
The scaffold's `fresh-gate.sh` and `git-env.sh` were extracted through the
shallow `--no-local` clone of GATE-PROMPT step 1: scaffold id
9471e3ec56ce9bc20f538868aafa29848a859d49, no EXTRACT FAILED. The run was
`systemd-run --user --scope --quiet -p CPUWeight=10000 -- env
PATH=$HOME/.cargo/bin:$PATH CARGO_TARGET_DIR=$HOME/.cache/nv3-target/gate-C-2a
TMPDIR=/var/tmp bash $fg/fresh-gate.sh 7e67114c1c608b2fd999347a4dffac322d75efd0`,
with stdout and stderr captured separately:

    fresh-gate: commit 7e67114c1c608b2fd999347a4dffac322d75efd0
    fresh-gate: base 9471e3ec56ce9bc20f538868aafa29848a859d49
    fresh-gate: checks passed (5122 files hashed in 6.13 s)
    fresh-gate: 2 file(s) matched through their eol conversion
    STEP test EXIT=0 / clippy EXIT=0 / fmt EXIT=0 / deny EXIT=0 / wasm32 EXIT=0 /
    core-paths-selftest EXIT=0 / enforcement-tests SKIPPED (no scripts/ or tools/ change) / api-surface EXIT=0
    GATE EXIT=0

Every `test result:` line is ok: 1,085 passed, 0 failed. No known load row
or zombie row appeared, so no re-run was needed. stderr held only the
wrapper's `exit=0`. `$fg` was removed afterwards.

## Scope
`git diff nucleus/v3-scaffold...7e67114c --name-only` lists 27 files, all
under `nucleus/v3/crates/nucleus-sql/`. The merge base is d44fdff1. No
protected path is touched. I re-ran Acceptance lines 6, 7 and 8, as amended
by A2 to A4, on a `git archive` extract of the tip: all PASS.

## Fixture (step 2)
I ran the committed `tests/support/pg17_catalog.sql` myself. Its sha256 is
180469f1…5bad, the same as the review's record. The image was
`docker.io/library/postgres@sha256:2d2b8998d31037bf721cfdf764d76ba74171b4fab3431b7f72c27c56ddbdf9e3`
(`PostgreSQL 17.11 (Debian 17.11-1.pgdg13+2)`), run through
`nucleus/v3/bench/nbench/bin/nb-podman run --rm --network=none` with the
record mounted read-only and the review's `run.sh` (a throwaway initdb, then
`psql -f`).
- **The extract:** 926 lines, sha256
  8ecc4fb2b3816d0e7ea2d96728db8678e18a3c977c6686b4326c5485d894cf6a,
  byte-identical to the review's.
- **After `filter.py`:** sha256
  eb205dc67a9ee3fd17b678b4e028e8ec8b77ce81ae4fd68be1fa4338060f3eff, with
  30 type, 59 cast, 215 oper and 330 func rows. It is byte-identical to the
  committed `pg17_fixture.tsv`.
- **Against the author's fixture (644e4a33…401a4):** `comm` finds 0 rows
  removed or changed and 70 rows added: the 34 `<>` operators, their 34
  `*ne` functions, `now()` 1299 and `count()` 2803. No existing row changed.

## PG 17.11 spot-checks (step 3)
I ran 79 statements both on the pinned image (`\gdesc` for names and types,
`VERBOSITY verbose` for SQLSTATE, message, DETAIL and HINT, and `EXPLAIN
VERBOSE` for join bindings, over §6's fixture DDL) and through the binder
on a scratch extract. The scratch is in `~/.cache/nv3-review/gate-C-2a/probe/`.

**These agree with PG17 and the doc:**
- `1 UNION 2.5`; varchar/text UNION in both orders; the CASE varchar/text
  pair; `coalesce(1::int2, 1::int4, 1.5)`; `VALUES (1), (2.5), (NULL)`;
  `greatest`/`least`; `ARRAY[1, 2.5]` and `ARRAY['a']`.
- The CASE ELSE-first 42804; `1 UNION true`; `INSERT … SELECT '1'::text`
  (42804 with its HINT); `1::date` 42846.
- USING (d) and USING (b) 42703 left and right; `t NATURAL JOIN u` gives
  `a, b, c, d`; NATURAL with no common column.
- `round(1)`, `1 + '1'`, `'a' || 'b'`, `length(1)` 42883 with its HINT,
  `int4($1)` 42725, the aggregates row.
- `WHERE 1` and `ON 1` 42804; `1 = 'abc'`, `nullif(1, 'a')`,
  `= ANY(ARRAY[1, 'x'])` and `UPDATE t SET a = 'x'` 22P02;
  `UPDATE t SET zz` 42703.
- The GROUP-BY pair (`"t.a"`), HAVING 42803, DISTINCT/ORDER BY 42P10,
  ORDER BY 2 42P10, `FOR UPDATE OF u` 42P01.
- `a, u` 42702, `t.a FROM t t1` with its HINT, the subquery's duplicate `x`
  42702.
- The literals (`- 2147483648` int4), `IS TRUE` 42804 and 22P02,
  `'true' AND true`, `NULL OR false`, `$1 IS NULL` 42P18, `SELECT $1` →
  `?column?` text, `INSERT INTO t(a) VALUES (1.5)` and `tv(v) VALUES (1)`.
- The review's RIGHT JOIN fix: the binder binds `u.a`; PG's EXPLAIN shows
  `u.a`.

**These diverge:** findings R1 to R4 below, NITs N1 to N3, and the §2.5
output names. The binder follows draft 2's §2.5 rule, which the review
(E-d) showed to be wrong against PG17: of the review's 12-column statement,
PG gives `int4, int4, a, a, a, text, case, coalesce, array, z, int8,
exists`, and the binder gives `text, int8, a, a, case, case, case, coalesce,
array, z, int4, exists`. This is a spec gap; the card is right to follow
the doc (Limit 4). Follow-up C-2a-F1.

## Findings: REWORK

**R1. NOTNULL is not an operator word, so §1.3's limit is bypassed and one
statement aborts the process.**
- `parse.rs` `is_operator_word` lists the doc's words except NOTNULL. Doc
  §1.3 names "ISNULL, NOTNULL". `Keyword::NOTNULL` is a pin keyword, so
  it reaches `_ => false` → `Kind::Word`.
- The pin's PostgreSQL dialect parses it as a postfix operator
  (`supports_notnull_operator` true; parser `Keyword::NOTNULL =>
  Expr::IsNotNull`), which the wrapper delegates.
- Observed on the tip (debug build, 2 MiB thread, as `t_bind_limits` runs):
  - `SELECT a NOTNULL … NOTNULL FROM t` with 10,001 NOTNULL binds; §1.3
    requires 54001.
  - With 20,000 it still binds.
  - With 30,000 (a 240 KB query) it ends in `thread '<unknown>' has
    overflowed its stack` / `fatal runtime error: stack overflow, aborting`
    (SIGABRT).
- This is exactly the failure §1.3 exists to prevent (I-BIND-LIMITS).
  WORDS-ANDOR-ONLY does not see it, because its pairs use IS.
- **Fix:** count NOTNULL. Add `t_bind_limits` cases for 10,000 NOTNULL
  (binds) and 10,001 (54001 with the DETAIL), as derived cases. Check the
  rest of §1.3's word list against `is_operator_word` once more.

**R2. §4's locking restrictions give the wrong message, and the tests were
reworded to match.**
- `bind/query.rs:301-321` wraps the four restrictions in `not_supported(…)`.
  `SELECT count(*) FROM t FOR UPDATE` → `not supported yet: FOR UPDATE is
  not allowed with aggregate functions`.
- Doc §4, and PG 17.11 (observed), give 0A000 `FOR UPDATE is not allowed
  with aggregate functions`, and likewise `… with GROUP BY clause`,
  `… with DISTINCT clause` and `… with UNION/INTERSECT/EXCEPT`, with
  FOR SHARE alike.
- `tests/bind_surface.rs:110-130` expects the prefixed text through
  `refused!`. That rewords six of the doc's pairs, which Limit 4 and
  "Do not: reword … a pair, message" forbid.
- **Fix:** use the doc's messages byte for byte, and check the six cases
  with the doc's text.

**R3. A three-part column reference drops its schema and binds to whatever
item has that name.**
- `bind/query.rs:1261` matches `[qualifier, column] | [_, qualifier,
  column]`, so the first part is never looked at.
- Observed:
  - `SELECT * FROM t WHERE s2.t.a = 1` binds, filtering on `public.t.a`.
    PG17 gives 42P01 `invalid reference to FROM-clause entry for table
    "t"`, DETAIL `There is an entry for table "t", but it cannot be
    referenced from this part of the query.`
  - So do `SELECT nosuch.t.a FROM t`, `SELECT public.s.a FROM (SELECT 1 AS
    a) s` and `SELECT public.x.a FROM t x`. PG17 refuses all three with that
    error, because a schema-qualified reference matches only an unaliased
    relation item of that relation.
- That returns rows where PG17 fails, from a qualifier the binder accepted
  and ignored (B4).
- **Fix:** take PG17's rule. A schema-qualified `schema.rel.col` matches
  only an unaliased relation item whose relation is `schema.rel`, and fails
  otherwise with the 42P01 above. Each case is a derived case observed on
  PG 17.11, as the review recorded its own. Or refuse the three-part form
  with 0A000.
- `SELECT public.t.a FROM t` and `SELECT s2.t.x FROM s2.t` must keep
  binding.

**R4. The E-e ruling, extended to the same gap's type half: refuse what
the spec does not yet define (below).**
- `SELECT a FROM t FULL JOIN u USING (a)` binds the merged column to `t.a`;
  PG17 binds `COALESCE(t.a, u.a)`.
- A USING or NATURAL join whose common columns differ in type binds with no
  check and no common type:
  - `SELECT * FROM t NATURAL JOIN pt` and `SELECT 1 FROM t JOIN pt USING
    (a, b)` bind. PG17 gives 42883 `operator does not exist: text =
    integer`.
  - `SELECT a + 2147483647 FROM t JOIN (SELECT 1::int8 AS a) s USING (a)`
    binds as integer. PG17 gives bigint, so the binder's plan would
    overflow where PG17 returns a value.
  - `SELECT a FROM t LEFT JOIN (SELECT 1::int8 AS a) s USING (a)` is
    integer here and bigint in PG17.
- **Fix:** until C-2a-F1 lands, refuse with 0A000 `not supported yet: %s`
  (Work 6's naming, listed in RESULT for the doc's next draft, T-5):
  - (a) a FULL join with a non-empty USING or NATURAL column list;
  - (b) a USING or NATURAL join any of whose common columns has two
    different types.
- Same-type INNER, LEFT and RIGHT joins and NATURAL with no common column
  keep binding, so no pair of the doc changes; I checked every USING and
  NATURAL pair of §2 to §5.

**R5. Card rules.**
- `types.rs:1209` has a non-test `unreachable!`, which Limit 2 forbids. I
  could not reach it through the dialect, but it must go.
- `match` on `sqlparser::ast` types with a `_` arm, against D-7:
  - `bind/dml.rs:78` (`SetExpr`);
  - `bind/expr.rs:1126,1128` (`Expr` in output naming);
  - `bind/query.rs:98,100` (`Expr`, `Value`);
  - `bind/query.rs:298` (`SetExpr` in the lock check).
- Acceptance line 8 greps only `surface.rs`, so it misses these.

## E-e ruling (step 4)
**It is a spec gap, not a defect against draft 2.**
- §2.4 says only that a USING or NATURAL join "exposes each common column
  once" and that each copy stays reachable. It does not say which copy, of
  what type, or through what comparison.
- §1.1's bound statement has no node for a merged value, so the card could
  not express PG17's `COALESCE(t.a, u.a)` without a spec change.

**C-2a may not merge with the divergence recorded.** It must refuse FULL
JOIN … USING or NATURAL with 0A000 until the spec says otherwise (R4a).
- The bound column reference names `t`'s entry and attribute directly
  (`ColumnRef` → (rte, attno) of `t`, not of the join's entry).
- So no later reader (C-3, C-4, C-2b's record) can tell it from a plain
  `t.a` and recover the FULL semantics. Every right-only row would read
  NULL, which is a wrong answer.
- Refusing never returns a wrong answer, and it narrows the slice by one
  combination for one follow-up's length.
- The same reasoning covers the type half (R4b), which PG17 resolves
  through the same `buildMergedJoinVar` / `transformJoinUsingClause` path.

## Mutation evidence (step 5)
- **How they ran:** every mutant got a fresh `git archive 7e67114c
  nucleus/v3 nucleus/v2 | tar -x -m` extract and a copy of one pristine
  target with nucleus-sql's artifacts deleted, 6 at a time. The baseline
  on a clean extract passed (10 binaries, all ok).
- **The card's mutants:** rows 1-39 used the review's definitions, which I
  re-read against each named site: 40 runs (row 28 twice), all caught by
  the test the card names. FIXTURE-POLY-ROWS-ABSENT's first failure is the
  pair, `array_length(ARRAY[1], 1)`.
- **Gate's own, on the riskiest logic:** all caught.
  - RIGHT-MERGED-LEFT (`kind == Right && false`) → t_bind_names.
  - USING-COPY-INVERTED (the right copy for every kind but RIGHT) →
    t_bind_names.
  - IO-FROM-STRING-ASSIGN (I/O from text admitted in assignment) →
    t_bind_types (`INSERT INTO t(a) SELECT '1'::text` binds).
  - AND-LEFT-UNCOERCED (the left operand of AND/OR not coerced) →
    t_bind_types (`WHERE 1 AND true` binds).
- **R1 is in effect a live uncaught mutant:** "a §1.3 word missing from
  the list". It went unseen because WORDS-ANDOR-ONLY strips every word but
  AND and OR at once, so only an all-or-nothing edit is caught.
- **Row 28's amended reading is acceptable.**
  - The doc's definition is "commas do not divide segments, so a
    statement's operator tokens count in total".
  - Under §1.3's max-combining groups, removing the comma reset alone
    leaves each `(-1)` row at depth 1, so the doc's INSERT pair cannot kill
    that edit.
  - The literal edit (28a) is killed by the derived two-item 6,000 `+`
    case. The doc's intended semantics (28b) are killed by the doc's own
    pair.
  - The missing pair is the doc's gap (C-2a-F1, item 4), not the card's.
- No mutant was committed. All extracts and targets are deleted, and
  `git status` in the worktree is clean apart from this file.

## NITs
- NIT: N1. `SELECT postgres.public.t.a FROM t` → 42601 `improper qualified
  name`; PG17 binds it. Refusal is safe, but the code is 42601, not 0A000.
  Fold it into R3's rule (database part checked, as §2.2 does for
  relations).
- NIT: N2. `SELECT j.a FROM (t JOIN u USING (a)) AS j` → 0A000 `aliased
  joins`; PG17 binds it. The name is outside §4's list; list it in RESULT
  (T-5).
- NIT: N3. `SELECT a AS x, a AS x FROM t ORDER BY x` → 42702; PG17 binds it
  (the review's anomaly). It is a refusal, not a wrong answer.
- NIT: the length-coercion explicit flag is keyed on `target.oid ==
  VARCHAR` rather than the function's arity. That is correct within §3.1,
  and it says so.
- NIT: the review's anomaly note says `pg17_catalog.sql` carries a
  "Revised 2026-11-29" header. That is correct and matches A6 ("as the
  review re-extracted them").

## Follow-ups
- **C-2a-F1 (spec card, C-2-binder draft 3; the review's C-2-SPEC-2-F2
  folded in).** It does the following:
  - (1) §2.4, a join's merged column: the left copy for INNER and LEFT,
    the right for RIGHT, and COALESCE of both for FULL. It adds a §1.1 node
    for the FULL case, and states the column's type through
    `select_common_type`, with the construct `JOIN/USING`, each side
    coerced. It states the implied `=` call per common column, resolved by
    §3.5 with its 42883 and 42725 and recorded with its function for §5.1
    (C-2b's record). Each point is observed on 17.11 (the pairs above).
    When it lands, a card lifts R4's refusals.
  - (2) §2.5's output-name rule, the review's strong/weak text.
  - (3) §6's fixture sentence, "§1.3–§5 … zero-argument functions
    included".
  - (4) A DEPTH-COUNTS-TOTAL pair that kills the comma-only edit (two
    select-list items of 6,000 `+`).
  - (5) §2.4's schema-qualified column reference (`schema.rel.col`,
    `db.schema.rel.col`), stating the rule R3 implements.
- **C-2a-F2 (C-2b's card, before its gate).** C-2b's record must hold the
  USING equality's function once C-2a-F1 defines it. Until then, C-2b's
  PRIV-USING pairs cover columns only, which C-2b's card should state as a
  known gap.
