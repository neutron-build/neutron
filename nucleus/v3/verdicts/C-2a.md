Card: C-2a
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: claude-code review subagent, T3 delegated task (C-2a confirming gate round 3, after rework 2), parent thread 45584af2-e651-490e-862c-3402320cffa3
Date: 2026-11-29
Gate-exit: GATE EXIT=0
Commit: 106f4d9c995179d9b9d1ffdfc203122144e45f4b
Mutants: R7a R7-PUSH-SKIPPED -> t_bind_surface, R7h R7-ONE-LEVEL -> t_bind_surface, R8a R8-CUSTOM-REFUSED -> t_bind_types, R8i R8-CAST-ONE-PART-NAME -> t_bind_resolve, W1 WALK-SUBQUERY-SKIPPED (ruling 1) -> t_bind_names, G1 G-ORDER-BY-AGGREGATE (ruling 2) -> t_bind_names, F3d F3-REPEATED-BEFORE-LOOKUP -> t_bind_names, gate's own X1 GROUPED-BEFORE-ORDER-BY (ruling 2) -> t_bind_names, gate's own X3 TYPE-AT-SCHEMA-AS-PATH -> t_bind_resolve, gate's own X4 JOIN-LEFT-TWICE -> t_bind_surface, gate's own X2 HAVING-AFTER-AGGREGATES -> UNCAUGHT (C-2a-F4)
Followups: C-2a-F4, C-2a-F5, C-2-SPEC-3-F2

## Gate run
The scaffold's `fresh-gate.sh` and `git-env.sh` were extracted through
GATE-PROMPT step 1's shallow `--no-local` clone. The scaffold id was
c4bc60139b91a30dc64b83e8952c8a6b78a3127a, with no EXTRACT FAILED. The run
was `systemd-run --user --scope --quiet -p CPUWeight=10000 -- env
PATH=$HOME/.cargo/bin:$PATH CARGO_TARGET_DIR=$HOME/.cache/nv3-target/gate-C-2a
bash $fg/fresh-gate.sh 106f4d9c995179d9b9d1ffdfc203122144e45f4b`, with
stdout and stderr captured separately:

    fresh-gate: commit 106f4d9c995179d9b9d1ffdfc203122144e45f4b
    fresh-gate: base c4bc60139b91a30dc64b83e8952c8a6b78a3127a
    fresh-gate: checks passed (5134 files hashed in 1.64 s)
    fresh-gate: 2 file(s) matched through their eol conversion
    STEP test EXIT=0 / clippy EXIT=0 / fmt EXIT=0 / deny EXIT=0 / wasm32 EXIT=0 /
    core-paths-selftest EXIT=0 / enforcement-tests SKIPPED (no scripts/ or tools/ change) / api-surface EXIT=0
    GATE EXIT=0

Every `test result:` line is ok (97 lines): 1,125 passed, 0 failed. No
known load row, zombie row or SIGTERM appeared, so no re-run was needed.
stderr was empty, and `$fg` was removed afterwards.

## Scope and base
- `git diff nucleus/v3-scaffold...106f4d9c --name-only` lists 28 files: 27
  under `nucleus/v3/crates/nucleus-sql/` and `nucleus/v3/verdicts/C-2a.md`.
  The rework (aa7fa358..106f4d9c) touches 12 files, all in the crate. No
  protected path is touched.
- The merge base is cd3bdfa6. A trial merge of `nucleus/v3-scaffold`
  (c4bc6013, A-3c-C-B only, all in `nucleus-store`) into the tip is clean:
  `git merge --no-commit` exit 0, no conflict.
- The card has no `## Host smoke` section, and no code calls `systemd-run`
  or a bus socket.

## The card's two amendments (Work 5, Work 9): faithful
I diffed `~/.cache/nv3-review/C-2a.card.pre-rw2.md` against the card.
- **Work 5.** A `Custom` name present and of §3.1 is now that type, named
  as the keyword spelling (§2.5). A modifier after it takes §3.1's typmod
  rules; on a type that takes none it is 42601. Absent is 42704, named as
  written after §2.1. This is §2.2/§2.3's lookup applied to §3.1's set,
  which the doc already required (Limit 4: the doc wins). The old text
  ("present → 0A000") contradicted it. Each clause agrees with 17.11 (see
  R8 below).
- **Work 9.** It adds the HAVING restriction, the push-down into FROM
  subqueries, and OF naming a subquery's alias. §4 says "PG17's
  restrictions" and "recorded on the relations they lock". The push-down
  is PG17's own reading. The doc does not spell it out, and C-2-SPEC-3-F2
  item 2 already records it. Faithful.

## How I checked
- Every probe ran twice:
  - through the crate: the implementer's read-only scratch test
    (`zz_scratch.rs`, read before use) over the committed `MemCatalog`, on
    a `git archive` extract of the tip, not the worktree;
  - on PostgreSQL 17.11 (`postgres@sha256:2d2b8998…9e3` through
    `nb-podman run --rm --network=none`, §6's fixture DDL, `\gdesc`,
    `VERBOSITY verbose`).
- Scratch: `~/.cache/nv3-review/gate-C-2a-c3/` (`q1.txt`, `q1.crate.txt`,
  `q1.pg.txt`, `q2.txt`, `priv.pg.txt`).
- `q1` is 84 statements: c2's p2, p3b, p5 and p6 replayed, plus 60 of mine.

## R6, R7, R8: closed
- **R6 closed.** The rename and its helper are gone. All seven c2
  statements (`SELECT 'y' FROM t GROUP BY 1`, the scalar-subquery,
  `HAVING true`, `'y', count(*)` and FROM-subquery forms) give `?column?`
  of type text, as on 17.11. `bind_names` asserts the doc's 19 names (R6
  mutant caught in the implementer's run).
- **R7 closed (option (a), PG17's push-down).** These agree with 17.11
  outcome for outcome:
  - `… (SELECT a FROM t) s FOR UPDATE`, with and without `OF s`: binds,
    with t's lock recorded in s's query.
  - `(SELECT count(*) FROM t) s FOR UPDATE` → 0A000 aggregates.
  - `SELECT 1 FROM t HAVING true FOR UPDATE`, and
    `… HAVING count(*) > 0 FOR UPDATE` → 0A000 HAVING (PG17's order).
  - Two levels deep: the lock lands in the innermost query.
  - `OF t` naming a relation inside a subquery → 42P01.
  - UNION, DISTINCT and GROUP BY inside a pushed-into subquery → their
    0A000s.
  - `t, (SELECT count(*) FROM u) s FOR UPDATE OF t` binds: a subquery the
    clause does not reach is not checked.
  - `ORDER BY count(*) FOR UPDATE` → 0A000 aggregates.
  - A sublink in WHERE gets no push-down.
  - LIMIT inside, NOWAIT carried, and joins inside a subquery.
  - `(VALUES (1)) v FOR UPDATE` and `… FOR UPDATE OF v` bind and lock
    nothing, as on 17.11.
- **R8 closed.** These agree with 17.11 code, message and output name:
  - every c2 statement;
  - `'x'::"varchar"(3)`, `pg_catalog.numeric(5,2)`, `pg_catalog.varchar(5)`
    and `"timestamp"(7)` (reduced to 6 with the WARNING);
  - `pg_catalog.int4(5)` and `"int4"(5)` → 42601, named as written;
  - `"varchar"(0)` → 22023;
  - `pg_catalog.numeric(5,2,3)` → 22023 `invalid NUMERIC type modifier`;
  - `nosuch.int4` → 3F000 `schema "nosuch"`;
  - `otherdb.pg_catalog.int4` → 0A000, and the `postgres.` form binds;
  - `"bpchar"` and `"bpchar"('x')` → 0A000, which stays the slice's refusal
    (17.11 runs it; it is outside §3.1);
  - `public.int4(1)` → 42883, `"varchar"('x')` and `pg_catalog.int4('1')`
    are casts, and `nosuch.int4(1)` → 3F000.

## C-2a-F3, the NITs, and the two rulings: correct
- **C-2a-F3 matches 17.11:**
  - `USING (a, a)` → 42701;
  - a repeated common column → 42702 `… in left table` or `… in right
    table`;
  - NATURAL with a left repeat of a non-common column binds;
  - `USING (a, zz, a)` → 42703 for `zz` first (look up, then repeat).
- **The NITs match 17.11:** `pg_catalog.coalesce(…)` in the 42883,
  `"public.int4"` in the 42704, and the 42703 DETAIL for
  `(SELECT t.a FROM s2.t) FROM t`.
- **Ruling 1, `column_refs()` visits FROM subqueries.** This is §5.1's
  "every column the statement reads: … subqueries".
  `SELECT s.b FROM (SELECT a + 1 AS b, c FROM t WHERE a > 1) s` reports
  s.b, then t.a (WHERE), t.a and t.c. The range table is binder-wide, so a
  FROM subquery inside a scalar subquery is visited once, through the range
  table (`q2`).
- **Ruling 2, an aggregate in ORDER BY groups the level.** This is §2.6's
  "an aggregate belonging to it". These agree with 17.11:
  - `SELECT a FROM t ORDER BY count(*)` → 42803 `"t.a"`;
  - `SELECT count(*) FROM t ORDER BY a` → 42803;
  - `SELECT 1 FROM t ORDER BY count(*)` binds;
  - `DISTINCT a … ORDER BY count(*)` → 42P10 first;
  - `ORDER BY (SELECT count(t.a) FROM u)` → 42803, and the `u.a` form
    binds.
  - `has_aggregate` is read after ORDER BY, so the lock restriction sees
    it too.

## Item 3: keyword type spellings in function position (a doc point, not a card defect)
- **Observed.** `varchar('x')`, `varchar(1)` and `numeric(1)` bind here as
  casts (and as `numeric(int4)`). 17.11 gives 42601 `syntax error at or
  near "'x'"` or `… at end of input`. Before c5ebe5dc the crate gave
  42883: also not PG's answer.
- **Ruling: a doc defect, for C-2-SPEC-3-F2.**
  - VARCHAR and NUMERIC are PG17 col_name keywords (catcode C), not
    reserved (R).
  - §1.3's dialect reserves only the 78 R words and otherwise parses as the
    PostgreSQL dialect, so the pin hands the binder a call.
  - §3.5 step 3, by its words, then makes it a cast to the type that name
    names.
  - The crate does what the doc says. The value equals the explicit cast,
    so no statement PG accepts gets a different answer. The superset is
    the doc's to close (reserve C words in function position at the parse
    step, or accept and say so).

## Item 4: doc-silent choices
None contradicts the doc. QUEUE's C-2-SPEC-3-F2 row already holds the
locks over subqueries and HAVING (item 2) and the quoted or qualified type
names (item 6). The following are not yet in it; this verdict adds them:
- (7) The order of `column_refs()`: the statement's own expressions, then
  each FROM subquery's query by range-table order.
- (8) Keyword type spellings in function position (item 3 above).
- (9) The R8 corners PG answers in its typmodin functions: a wrong modifier
  count, and a modifier beyond int4 (C-2a-F4 implements them once stated).
  Also OF naming a VALUES list (binds and locks nothing), and OF naming a
  join alias (17.11: 0A000 `FOR UPDATE cannot be applied to a join`; here
  aliased joins are refused earlier, by name).

## Item 5: interface changes C-2b must know
- `RteKind::Subquery { query: Box<BoundQuery> }`: the FROM subquery's bound
  query stays in its entry.
- Row locks are no longer all in the statement's top `BoundQuery.locks`. A
  pushed-down lock is in the `locks` of the query that owns the relation,
  that is, a FROM subquery's `query`. A subquery's own clause is there too,
  as is an expression subquery's own clause in its query.
- `column_refs()` now includes the columns read inside FROM subqueries.
  C-2b Work 1.b wants exactly this. Its tests' expected records must
  include those columns.
- **C-2b needs an amendment: C-2a-F5.** Its Work 1.e ("a locking clause
  puts `update = Some(empty)` on each relation it locks") does not say
  where the locks are.
  - A record that reads only the top query's `locks` misses every
    pushed-down lock. That would let a role with SELECT alone run
    `SELECT * FROM (SELECT a FROM t) s FOR UPDATE`.
  - 17.11, as a role with SELECT on t and u: that statement → 42501
    `permission denied for table t`. So do `SELECT * FROM t FOR UPDATE`,
    `SELECT (SELECT a FROM u LIMIT 1 FOR UPDATE)` (table u) and
    `(SELECT a FROM t) s, u FOR UPDATE OF u` (table u) (`priv.pg.txt`).

## Mutation evidence (item 6)
- **How they ran:** each mutant got a fresh `git archive 106f4d9c nucleus/v3
  nucleus/v2 | tar -x -m` extract, and a copy of a pristine target with
  nucleus-sql's artifacts deleted. Up to 6 ran at once, on the named test
  binaries only.
- **Baseline:** a clean extract passed `bind_names`, `bind_limits` and
  `bind_surface`.
- **Results:** the implementer's mutants were re-read against the sites
  before use.

  | Mutant | Kind | Result |
  |---|---|---|
  | R7a R7-PUSH-SKIPPED | R7 | caught, t_bind_surface |
  | R7h R7-ONE-LEVEL | R7 | caught, t_bind_surface |
  | R8a R8-CUSTOM-REFUSED | R8 | caught, t_bind_types |
  | R8i R8-CAST-ONE-PART-NAME | R8 | caught, t_bind_resolve |
  | W1 WALK-SUBQUERY-SKIPPED | ruling 1 | caught, t_bind_names |
  | G1 G-ORDER-BY-AGGREGATE | ruling 2 | caught, t_bind_names |
  | F3d F3-REPEATED-BEFORE-LOOKUP | F3 | caught, t_bind_names |
  | X1 (gate's own) GROUPED-BEFORE-ORDER-BY: the decision moved back before ORDER BY is bound, the faithful pre-rework form | ruling 2 | caught, t_bind_names |
  | X2 (gate's own) HAVING-AFTER-AGGREGATES: §4's order swapped | R7 | **UNCAUGHT** |
  | X3 (gate's own) TYPE-AT-SCHEMA-AS-PATH: step 3 looks a qualified name up on the path | R8 | caught, t_bind_resolve |
  | X4 (gate's own) JOIN-LEFT-TWICE: a chained join re-adds its left input | R7 | caught, t_bind_surface |

- **X2:** behaviour is right (`HAVING count(*) > 0 FOR UPDATE` → HAVING on
  both), but no test holds HAVING and an aggregate together. This is
  C-2a-F4.
- No mutant was committed. Every extract, target and the probe extract are
  deleted. The worktree is clean.

## Findings: MERGE-WITH-FOLLOWUPS
- R6, R7 and R8 are closed. C-2a-F3, the three NITs and both rulings are
  right against the doc and 17.11. The full fresh gate passes.
- Two new defects are found, both in the rework's `custom_type`
  (`types.rs`). Neither touches a statement a client would write, so they
  are follow-ups rather than a fourth round:
- **(a) A scale beyond i64 wraps** (`*s as i64`).
  - `SELECT 1::pg_catalog.numeric(5, 18446744073709551615)` binds as
    `numeric(5,-1)` (a value of 0). 17.11 gives 22003 `value
    "18446744073709551615" is out of range for type integer`.
  - `… (5, 9223372036854775808)` gives `NUMERIC scale -9223372036854775808
    must be …` instead of that 22003.
  - It is the one place a statement PG refuses binds. Cheap, and C-2a-F4's
    first item.
- **(b) A wrong modifier count gives 42601, not 22023.**
  - `'x'::"varchar"(1,2)` and `'1'::"time"(1,2)` → 42601 `type modifier is
    not allowed for type "varchar"` (or `"time"`).
  - 17.11 gives 22023 `invalid type modifier`, from `anychar_typmodin` and
    `anytime_typmodin`.
  - It refuses either way; the doc has no pair for it.

NIT: the scratch walker's `locks_of` (implementer's tool, not shipped) does
not descend into expression subqueries. It is mentioned only so that no
one reads its `locks []` on `q2` as a crate result.

## Follow-ups
- **C-2a-F4 (binder, small; C-2b may carry it).** It covers:
  - `custom_type`: a modifier outside int4 is 22003 `value "%s" is out of
    range for type integer`, as 17.11 gives it (no `as i64` wrap, so
    `numeric(5, 18446744073709551615)` never binds).
  - A wrong count on varchar, time, timestamp, timestamptz and interval is
    22023 `invalid type modifier` (pairs observed above; the doc pair comes
    via C-2-SPEC-3-F2 item 9).
  - A `t_bind_surface` row holding HAVING and an aggregate with a lock
    (`SELECT 1 FROM t HAVING count(*) > 0 FOR UPDATE` → HAVING), so that
    X2 is caught.
- **C-2a-F5 (card amendment to C-2b, before C-2b launches).** It covers:
  - Work 1.e: the locks are every `RowLock` of every `BoundQuery` in the
    statement: the top query, each range-table entry's
    `RteKind::Subquery { query }` (its own clauses and those pushed down),
    and each expression subquery's query.
  - Work 1.b's expected records include the columns read inside FROM
    subqueries (`column_refs()` now reports them).
  - Two `t_priv_check` pairs from 17.11:
    - as a role with SELECT on t only,
      `SELECT * FROM (SELECT a FROM t) s FOR UPDATE` → 42501
      `permission denied for table t`;
    - `SELECT * FROM (SELECT a FROM t) s, u FOR UPDATE OF u` needs UPDATE
      on u alone.
  - A mutant PRIV-LOCK-TOP-ONLY (locks read from the top query only),
    killed by the first pair.
- **C-2-SPEC-3-F2 (existing; add items 7–9 above).** These are the
  `column_refs()` order, keyword type spellings in function position, and
  the typmodin corners with OF on VALUES and join aliases.
