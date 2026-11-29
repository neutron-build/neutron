Card: C-2a
Class: core
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: claude-code review subagent, T3 delegated task (C-2a confirming gate after rework 1), parent thread 45584af2-e651-490e-862c-3402320cffa3
Date: 2026-11-29
Gate-exit: GATE EXIT=0
Commit: d43a2d457d3dd1b31f1035af538d0738dbf4ec31
Mutants: MERGED-LEFT-ALWAYS -> t_bind_names, MERGED-INNER-CONVERTED -> t_bind_names, MERGED-UNCONVERTED -> t_bind_names, MERGED-NO-COMMON-TYPE -> t_bind_names, MERGED-FULL-ONE-COPY -> t_bind_names, MERGED-TYPMOD-BLIND -> t_bind_names, own QUOTED-KEYWORD (O6) -> t_bind_names, gate's own R3-DB-AFTER-RELATION -> t_bind_names, gate's own INNER-BOTH-CHANGE-RIGHT -> t_bind_names (all caught)
Followups: C-2a-F3, C-2-SPEC-3-F2

## Gate run
The scaffold's `fresh-gate.sh` and `git-env.sh` were extracted through
GATE-PROMPT step 1's shallow `--no-local` clone. The scaffold id was
c4bc60139b91a30dc64b83e8952c8a6b78a3127a, with no EXTRACT FAILED. The run
was `systemd-run --user --scope --quiet -p CPUWeight=10000 -- env
PATH=$HOME/.cargo/bin:$PATH CARGO_TARGET_DIR=$HOME/.cache/nv3-target/gate-C-2a
bash $fg/fresh-gate.sh d43a2d457d3dd1b31f1035af538d0738dbf4ec31`, with
stdout and stderr captured separately:

    fresh-gate: commit d43a2d457d3dd1b31f1035af538d0738dbf4ec31
    fresh-gate: base c4bc60139b91a30dc64b83e8952c8a6b78a3127a
    fresh-gate: checks passed (5134 files hashed in 2.61 s)
    fresh-gate: 2 file(s) matched through their eol conversion
    STEP test EXIT=0 / clippy EXIT=0 / fmt EXIT=0 / deny EXIT=0 / wasm32 EXIT=0 /
    core-paths-selftest EXIT=0 / enforcement-tests SKIPPED (no scripts/ or tools/ change) / api-surface EXIT=0
    GATE EXIT=0

Every `test result:` line is ok: 1,125 passed, 0 failed. No known load row,
zombie row or SIGTERM appeared, so no re-run was needed. stderr was empty,
and `$fg` was removed afterwards. The gate passing does not change the
verdict: R6 to R8 are behaviours the tests do not pin (R6's test pins the
wrong value).

## Scope
`git diff nucleus/v3-scaffold...d43a2d45 --name-only` lists 28 files: 27
under `nucleus/v3/crates/nucleus-sql/` and `nucleus/v3/verdicts/C-2a.md`
(the previous verdict). The merge base is cd3bdfa6; the scaffold has since
moved to c4bc6013 (A-3c-C-B only). No protected path is touched. The card
has no `## Host smoke` section (no line starts a container), and no code
calls `systemd-run` or a bus socket. I re-ran Acceptance lines 6, 7 and 8
on a `git archive` extract of the tip: all PASS.

## How I checked
Every claim below was run twice: through the crate (a scratch test over the
committed `MemCatalog`, on an extract that is not the worktree) and on
PostgreSQL 17.11 (`docker.io/library/postgres@sha256:2d2b8998…9e3`, through
`nb-podman run --rm --network=none`, §6's fixture DDL, `\gdesc` and
`VERBOSITY verbose`). The scratch is in `~/.cache/nv3-review/gate-C-2a-c2/`
(`p1`–`p8`, `*.crate.txt`, `*.pg.txt`).

## R1–R5 of verdict bdb71b6c: closed
- **R1 closed.** `parse.rs:483` lists NOTNULL. ISNULL, which is not a pin
  keyword, is matched by its text. Every other word of §1.3's list is a pin
  keyword in the arm. `t_bind_limits` holds 10,000 NOTNULL (binds) and
  10,001 (54001 with the operator DETAIL), plus a per-word depth check.
- **R2 closed.** `LockNotAllowed` gives `FOR UPDATE|FOR SHARE is not allowed
  with %s` with no prefix. All of §4's pairs are byte-exact in
  `t_bind_surface` and agree with 17.11.
- **R3 closed, in the doc's order.**
  - The database is checked first (0A000, also as `r2` for
    `otherdb.s2.t.x`).
  - USAGE comes next (42501: as `r2`, `s2.t.x`, `s2.zz.x`,
    `postgres.s2.t.x` and `s2.t.*`, and inside a scalar subquery).
  - The three 42P01 forms follow: the HINT form, the DETAIL form and
    `missing FROM-clause entry`.
  - 42P09 applies to a shared qualifier (`t.x` and `t.*` over `s2.t, t`),
    and 42712 to `t, public.t` and `s2.t, t AS t`.
  - Every statement of §2.4's paragraph, plus 14 derived ones (nested
    levels, joins, `postgres.public.zz.a`, `otherdb.nosuch.t.a`), gives
    17.11's code, message, DETAIL and HINT. All of §2.4's 60 statements are
    cases of `t_bind_names`; `PREPARE p(text) AS SELECT $1` is in
    `t_bind_types`.
- **R4 closed.** I checked the equality's 42883 in both orders (NATURAL and
  USING), the `JOIN/USING` 42804, and each of draft 3's merged-column pairs
  (INNER, LEFT, RIGHT and FULL; int8 and numeric(5,2) subqueries;
  varchar(3) against varchar(5), RIGHT included; `numeric(5,2)` kept when
  both copies agree). Type and typmod match 17.11 in every case. The
  copy-read rule is pinned by mutants 46–51 and by my G2.
- **R5 closed.** No `unreachable!`, `panic!`, `unwrap()` or `expect(` is
  left in `src/`. Of the 20 `_ =>` arms in `src/`, none matches a
  `sqlparser::ast` type. Their scrutinees are `Keyword` and `Token`
  (tokenizer types), OID constants, strings, slices, tuples, and the
  crate's own `Head` and `Written`. `figure_colname`'s `AExpr` match, the
  lock walk's `SetExpr` match and `LockType` are exhaustive.

## The five changes beyond the verdict: all in scope
Each one agrees with 17.11 (observed here) and with the doc. None is scope
creep.
- **(1) ON sees only the join's two inputs.** `t, u JOIN pt ON t.a = pt.a`
  and `t JOIN (u JOIN pt ON t.a = pt.a) ON true` give 42P01 with DETAIL.
  `t JOIN u ON true JOIN pt ON t.a = pt.a` binds, and so do correlated
  subqueries in ON. This is §2.4's scope rule applied as PG17's
  `transformFromClauseItem` applies it.
- **(2) Quoted `"coalesce"` and `"nullif"` are functions** (42883, as on
  17.11), by §2.1. Also `pg_catalog.coalesce` → 42883 (17.11 names it
  `pg_catalog.coalesce`: see NIT).
- **(3) `t.*` and `u.*` for a join input** give that input's columns
  (§2.4's `q.*`), as 17.11 does.
- **(4) The locking restrictions reach through parentheses.**
  `(SELECT count(*) FROM t) FOR UPDATE`, `((… GROUP BY a)) FOR SHARE` and
  `(… UNION …) FOR UPDATE` give 17.11's 0A000.
- **(5) RETURNING `*` binds in `Clause::Returning`.** This is D-6's clause
  per column reference, which §5.1's record needs. A scalar subquery inside
  RETURNING is tagged `Returning` too, which is consistent.

## ESCALATE rulings
- **(a) Not a doc/PG disagreement. The crate contradicts the doc: R6.**
  Draft 3's observed pair (§2.5) gives `?column?`, `?column?` for `'y'` and
  `NULL` (items 8 and 9; the doc's `text` is item 7, `'x'::text`). 17.11
  gives `?column?` too. The crate names them `text`, and
  `tests/bind_names.rs:121-126` asserts `text`.
- **(b) No divergence found.** Twelve probes of a weak or `?column?` name in
  a bare ORDER BY or GROUP BY agree with 17.11, outcome for outcome:
  `ORDER BY int4`, `"case"`, `"varchar"`, `"?column?"` (42702 for two),
  `GROUP BY int4`, `int8`, `text`, and others. §2.6's "an output column's
  name" includes weak names, as PG17's `resname` does. No follow-up. If the
  worker has a statement where they differ, it must be cited with its
  17.11 output.
- **(c) A defect in C-2a's scope: R8.** It is §2.2/§2.3's "a qualified …
  type" and §3.1's set. Work 5's "`Custom` present → 0A000" covers a type
  outside §3.1, and the doc wins (Limit 4). Alone it would be a follow-up,
  since it refuses and never returns a wrong answer. It is in code this
  rework edits and is cheap, so fix it now.

## Findings: REWORK

**R6. Unknown literals in a grouped level are named `text`, against
draft 3's §2.5 pair and PG 17.11, and the test was written to match.**
- **Where:**
  - `bind/query.rs:699-707` renames a bare unknown literal to `text` in a
    grouped level. Its comment cites "§2.5's pair; PG17, observed", and
    both say `?column?`.
  - This is draft 2's behaviour, kept through the rework (it is in
    7e67114c at `:600`).
  - Work 7 and Work 10 require draft 3's names, and Limit 4 forbids
    asserting otherwise.
- **Observed on 17.11:** each of the following gives `?column?` of type
  text. The crate gives `text` for all five:
  - `SELECT 'y' FROM t GROUP BY 1`;
  - `SELECT (SELECT 'y' FROM t GROUP BY 1)`;
  - `SELECT 'y' FROM t HAVING true`;
  - `SELECT 'y', count(*) FROM t`;
  - `SELECT * FROM (SELECT 'y' FROM t GROUP BY 1) s`.
- **Fix:**
  - Delete the rename (and `is_bare_unknown_literal` if it is then unused).
  - Assert the doc's 19 names at `bind_names.rs:121`.
  - Add the five statements above as derived cases.

**R7. A locking clause over a FROM subquery is accepted and ignored (B4),
and the HAVING restriction is missing.**
- **Where:**
  - `locked_relations` (`bind/query.rs:2021-2047`) skips
    `RteKind::Subquery`. It is unchanged since 7e67114c, and the previous
    gate missed it.
  - §4 says a locking clause is "recorded on the relations they lock … with
    PG17's restrictions". `check_lock`'s own doc cites PG17's
    `CheckSelectLocking`.
- **Observed:**
  - `SELECT * FROM (SELECT a FROM t) s FOR UPDATE` binds with `locks: []`.
    17.11 locks t's rows (the lock is pushed down into the subquery).
  - `SELECT * FROM (SELECT count(*) FROM t) s FOR UPDATE` binds; 17.11 gives
    0A000 `FOR UPDATE is not allowed with aggregate functions`.
  - `… FROM (SELECT a FROM t) s FOR UPDATE OF s` → 42P01 here; 17.11 binds
    it.
  - `SELECT 1 FROM t HAVING true FOR UPDATE` binds; 17.11 gives 0A000
    `FOR UPDATE is not allowed with HAVING clause` (`CheckSelectLocking`
    checks it between GROUP BY and the aggregates).
- **Effect:** a `SELECT … FOR UPDATE` whose plan would lock no row is the
  wrong answer B4 exists to stop.
- **Fix, one of these** (record which in RESULT for the doc's next draft,
  T-5):
  - (a) PG17's rule: push the lock into each FROM subquery, recursively,
    and record its base relations. Apply the restrictions to that
    subquery. Let OF name a subquery's alias.
  - (b) Refuse a locking clause that reaches a FROM subquery with 0A000
    `not supported yet: %s`, under a name of Work 6's kind.
- **Either way:**
  - Add the HAVING restriction (`FOR UPDATE|FOR SHARE is not allowed with
    HAVING clause`, in PG17's order).
  - Add the statements above as derived cases.
  - `SELECT * FROM (VALUES (1)) v FOR UPDATE` must keep binding (17.11 binds
    it and locks nothing).

**R8. Quoted or schema-qualified spellings of §3.1 types fail with 42601
(ESCALATE c).**
- **Where:**
  - `types.rs:1047-1052`: a `Custom` type with no modifiers that resolves
    to a §3.1 type returns `TypmodNotAllowed`. The comment assumes
    modifiers were written, but that branch runs only when none were.
  - The modifiers case goes to the 0A000 branch above it, so it is
    inverted.
- **Observed (crate → 17.11):**
  - `SELECT 1::pg_catalog.int4`, `1::"int4"`, `CAST(1 AS "numeric")`,
    `'1'::"varchar"`, `pg_catalog.int4 '1'`, `"numeric" '1'`,
    `"interval" '1 day'` and `'{1}'::"int4"[]` → 42601 `type modifier is
    not allowed for type "…"` here. 17.11 binds each as the §3.1 type, with
    the names `int4`, `numeric`, `varchar` and `interval`.
  - `1::text(5)` → 0A000 `not supported yet: type TEXT with type modifiers`
    here; 17.11 gives 42601 `type modifier is not allowed for type "text"`.
- **Fix:**
  - A `Custom` name that resolves (§2.3) to a §3.1 type, with no modifiers,
    is that type, named by §2.5 as the keyword spelling is.
  - With modifiers on a type that takes none, it is 42601 as PG17 has it.
    `varchar`, `numeric` and the time types written as `Custom` with
    modifiers take §3.1's typmod rules or stay 0A000, with the choice
    recorded in RESULT.
  - Add the cases above as derived cases.
  - `SELECT '1'::"bpchar"` stays 0A000 `not supported yet: type character`
    (outside §3.1), and `1::"nosuch"` stays 42704.

## Anomalies (step 5)
- **Bind time on USING chains is quadratic. No bound now; a spec
  follow-up.**
  - Measured on the tip (`SELECT a FROM t FULL JOIN u u0 USING (a) …`).
    The parse step itself stays at 107 ms or less.

    | FULL joins | Statement size | Debug build | Release build |
    |---|---|---|---|
    | 1,250 | 34 KB | 1.4 s | 0.72 s |
    | 2,500 | 69 KB | 5.4 s | 2.6 s |
    | 5,000 | 139 KB | 19.1 s | 8.9 s |

  - The release 5,000-join statement also completes on a 2 MiB thread
    (§1.3's floor).
  - No §1.3 limit applies:
    - JOIN and USING are not operator words, so the operator depth is 0;
    - the pin parses a flat join chain into a list, so the nesting limit
      never trips.
  - Limit 5 forbids the card adding a bound.
  - The cost comes from §1.1's merged column held by value: each FULL
    join's COALESCE copies the previous one. A sharing node, or a §1.3
    bound, is the doc's to choose (C-2-SPEC-3-F2 item 1). C-5's statement
    timeout is no defence at bind time.
- **Doc gaps against PG:**
  - FOR UPDATE on the nullable side of an outer join: 17.11's `\gdesc`
    binds `SELECT t.a FROM t LEFT JOIN u ON true FOR UPDATE [OF u]`, because
    the error is raised by the planner. It is C-3's, and the doc should say
    so.
  - ARRAY(subquery): §2.5 names it, but §4 does not admit it. The crate
    refuses it with 0A000 `not supported yet: subquery arguments` (17.11
    binds it); the name is not in §4's list.
  - The LATERAL hint matches §2.4's pair. I did not re-probe the NATURAL
    message or the RowDescription base relation.
  - All of these go to C-2-SPEC-3-F2.

## Mutation evidence (step 6)
- **How they ran:** each mutant got a fresh `git archive d43a2d45 nucleus/v3
  nucleus/v2 | tar -x -m` extract and a copy of a pristine target with
  nucleus-sql's artifacts deleted, 6 at a time. The baseline on a clean
  extract passed (`bind_names`, `bind_limits` and `bind_surface`).
- **Results:**

  | Mutant | Definition | Result |
  |---|---|---|
  | 46–51 | The worker's, re-read against the sites | caught by `t_bind_names` |
  | O6 | The worker's | caught (`SELECT "coalesce"(1,2)` binds) |
  | G1, gate's own, R3's order: R3-DB-AFTER-RELATION | The four-part branch calls `find_relation` before the database check | caught (`r2`'s `SELECT otherdb.s2.t.x FROM t` → 42501 instead of 0A000) |
  | G2, gate's own: INNER-BOTH-CHANGE-RIGHT | An INNER join whose copies both change reads the right copy | caught (`SELECT a FROM t JOIN (SELECT n AS a FROM tv) v USING (a)` reads v's relabelled copy) |

- No mutant was committed. Every extract and target is deleted.

## NITs
- NIT: `SELECT pg_catalog.coalesce(1,2)` → 42883 naming `coalesce(…)`;
  17.11 names `pg_catalog.coalesce(…)`.
- NIT: `SELECT 1::public.int4` → 42704 `type "int4" does not exist`; 17.11
  names it as written, `"public.int4"`.
- NIT: `SELECT (SELECT t.a FROM s2.t) FROM t` → 42703 with no DETAIL; 17.11
  adds `There is a column named "a" in table "t", but it cannot be
  referenced from this part of the query.` No pair gives it.

## Follow-ups
- **C-2a-F3 (binder, after C-2-SPEC-3-F2 states the pairs).** Duplicates in
  a USING list or input.
  - `SELECT * FROM t JOIN u USING (a, a)` binds here with columns `a, a, b,
    c, d`. That breaks §2.4's "exposes each common column once". 17.11 gives
    42701 `column name "a" appears more than once in USING clause`.
  - A common column that appears twice in one input
    (`(SELECT 1 AS a, 2 AS a) x JOIN t USING (a)`, and NATURAL alike) gives
    42702 `column reference "a" is ambiguous` here. 17.11 gives 42702
    `common column name "a" appears more than once in left table` (or
    `right table`).
  - The three NITs above may ride along.
- **C-2-SPEC-3-F2 (spec, C-2-binder draft 4).** It covers:
  - (1) §1.1/§1.3: the cost of USING and NATURAL chains. Either a node that
    shares a join's merged column, or a stated bound, with the measurement
    above.
  - (2) §4: a locking clause over FROM subqueries and the HAVING
    restriction, stated with their pairs. If R7 takes option (b), add the
    refusal's name.
  - (3) §2.4: the USING-duplicate pairs of C-2a-F3.
  - (4) §2.5 against §4: ARRAY(subquery), admitted or named as refused.
  - (5) FOR UPDATE on the nullable side of an outer join, as C-3's.
  - (6) §2.2/§2.3: quoted and schema-qualified type names (R8's pairs).
