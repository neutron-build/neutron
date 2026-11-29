Card: C-2b
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: claude-code review subagent, T3 delegated task (C-2b P gate, risk tier R, effort max), parent thread 45584af2-e651-490e-862c-3402320cffa3
Date: 2026-11-29
Gate-exit: GATE EXIT=0
Commit: 55b6293fdccd82daff73a9689ea1121c09f6effb
Mutants: PRIV-RETURNING-UNRECORDED -> t_priv_check+t_priv_record, PRIV-LOCK-UNRECORDED -> t_priv_check+t_priv_record, PRIV-USING-UNRECORDED -> t_priv_check+t_priv_record, PRIV-USING-LEFT-UNRECORDED -> t_priv_check+t_priv_record, PRIV-ARBITER-UNRECORDED -> t_priv_check+t_priv_record, PRIV-EXCLUDED-UNRECORDED -> t_priv_check+t_priv_record, PRIV-UPSERT-UPDATE-UNRECORDED -> t_priv_check+t_priv_record, PRIV-DEFAULT-COL-UNRECORDED -> t_priv_check+t_priv_record, PRIV-WHERE-UNRECORDED -> t_priv_check+t_priv_record, PRIV-OPFUNC-UNRECORDED -> t_priv_check+t_priv_record, PRIV-AT-BIND-ONLY -> t_priv_check, PRIV-BIND-ROLE -> t_priv_check, PRIV-ANY-COLUMN -> t_priv_check, PRIV-EMPTY-SET-PASSES -> t_priv_check, USAGE-UNCHECKED -> t_priv_check, PATH-NOT-REBOUND -> t_bind_reuse, USAGE-NOT-REBOUND -> t_bind_reuse, PRIV-USING-EQ-UNRECORDED -> t_priv_check+t_priv_record, PRIV-MERGED-CAST-UNRECORDED -> t_priv_check+t_priv_record, PRIV-LOCK-TOP-ONLY -> t_priv_check+t_priv_record, gate's own G1 ON-READS-UNRECORDED -> UNCAUGHT (C-2b-F2), gate's own G2 GROUP-HAVING-ORDER-UNRECORDED -> UNCAUGHT (C-2b-F2), gate's own G3 CHECK-DELETE-SKIPPED -> t_priv_check, gate's own G4 REUSE-NEWER-VERSION-VALID -> t_bind_reuse, gate's own G5 HOLDS-SET-DROPS-LAST -> t_priv_check
Followups: C-2b-F1, C-2b-F2, C-2-SPEC-3-F3

## Summary
The card's own work is correct. The record, the check, USAGE at binding and
the reuse predicate do what §5 and the card say over the bound statement
they are given. All 20 card mutants die on the pairs the card names. T-3,
T-4 and T-5 hold on PG 17.11. The fresh-gate run is green.

The security hunt found two places where the base binder (card C-2a) drops
expressions from the bound statement. The record is a pure function of that
statement (D-2), so it misses what was dropped, and `check` passes
statements that PG 17.11 denies (observed on both sides):
- `x op ANY|ALL (array)`;
- the joins among UPDATE … FROM and DELETE … USING items.

The fix is in C-2a's files (`bind/expr.rs`, `bind/dml.rs`, `statement.rs`).
They are outside this card's Limit 1 and D-1, so it is follow-up C-2b-F1,
not REWORK. The precedent is ESCALATEs 2 and 3, filed as C-2a-F6.

Nothing calls `check` yet: C-5 and C-6 are its callers. So merging this card
opens no path. **C-2b-F1 must merge before any card calls
`privileges::check`.** The same drops also break execution: C-3 would build
`a = ANY (ARRAY[b])` with no right operand, and an UPDATE … FROM join with
no ON condition.

## Gate run
- **Extract.** The scaffold's `fresh-gate.sh` and `git-env.sh` came through
  GATE-PROMPT step 1's shallow `--no-local` clone (no replace objects, no
  graft file, hooks path /dev/null). The scaffold id was
  cb65960e0a7b06d4f6784642a99bd2e79df3191a. No EXTRACT FAILED.
- **Command.** `cd ~/Workspace/neutron-v3 && PATH=$HOME/.cargo/bin:$PATH
  CARGO_TARGET_DIR=$HOME/.cache/nv3-target/gate-C-2b systemd-run --user
  --scope --quiet -p CPUWeight=10000 -- bash $fg/fresh-gate.sh
  55b6293fdccd82daff73a9689ea1121c09f6effb`, with stdout and stderr captured
  to separate files.
- **Output:**

      fresh-gate: commit 55b6293fdccd82daff73a9689ea1121c09f6effb
      fresh-gate: base cb65960e0a7b06d4f6784642a99bd2e79df3191a
      fresh-gate: checks passed (5144 files hashed in 3.19 s)
      fresh-gate: 2 file(s) matched through their eol conversion
      STEP test EXIT=0 / clippy EXIT=0 / fmt EXIT=0 / deny EXIT=0 / wasm32 EXIT=0 /
      core-paths-selftest EXIT=0 / enforcement-tests SKIPPED (no scripts/ or tools/ change) / api-surface EXIT=0
      GATE EXIT=0

- **Tests.** 101 `test result:` lines, all ok: 1,150 passed, 0 failed, 1
  ignored. The ignored one is the existing measurement test in
  `spikes/e1-mvcc/tests/cost_profile.rs`.
- **Clean run.** No known load row, zombie row or SIGTERM appeared, so there
  was no re-run. stderr was empty, and `$fg` was removed afterwards.

## Scope, base and commits
- **Scope.** `git diff nucleus/v3-scaffold...55b6293f --stat` lists 13 files,
  all under `nucleus/v3/crates/nucleus-sql/` (+2,275 −36):
  - new: `src/priv.rs`, `src/reuse.rs`, `tests/priv_record.rs`,
    `tests/priv_check.rs`, `tests/bind_reuse.rs`;
  - edited: `src/lib.rs`, `src/statement.rs`, `src/bind/mod.rs`,
    `src/bind/name.rs`, `src/bind/dml.rs`, `src/error.rs`,
    `tests/support/mod.rs`, `tests/bind_names.rs`.
- **Limit 1.** Each file is in Limit 1 as amended. There is no protected
  path and no `Cargo.toml` change.
- **Base.** The base is the scaffold tip cb65960e, which holds C-2a's merge.
- **Doc.** `docs/C-2-binder.md` is draft 3: the date-normalised sha256 is
  4551133d…f4f4, as the card pins.
- **Commits.** The first four are the runner's: they lack the GLM trailer and
  use a one-colon subject (`C-2b the …`). The implementer disclosed this.
  NIT only.

## Acceptance (fresh `--no-local` clone of 55b6293f, lines run verbatim)
- Lines 1–9 all pass (rc 0). Line 2: 12 tests passed, 0 failed.
- Line 10 is the fresh-gate run above: `GATE EXIT=0`.
- I diffed each line against the card's text before running it.

## The card's amendments (rulings asked for)
1. **C-2a-F5 (11-29) is faithful to draft 3.**
   - Rule b's FROM-subquery columns follow §5.1 ("subqueries") and §8 O-8
     ("Columns are recorded as PG17 records them, read or not").
   - Rule e collects locks from every `BoundQuery`. That follows §5.1
     ("UPDATE with an empty set on each relation it locks") and §4 ("recorded
     on the relations they lock").
   - Row 20, PRIV-LOCK-TOP-ONLY, is labelled honestly as not yet the doc's
     (C-2-SPEC-3-F2 item 2). Its pair is observed on 17.11: as r3,
     `SELECT * FROM (SELECT a FROM t) s FOR UPDATE` gives
     `permission denied for table t` (impl x3.out, X3).
2. **Acceptance line 7, `grep -qxF`, is faithful.** As a BRE, `["std"]` was a
   bracket expression, so the line could never match. `-F` makes it the
   literal check Limit 1 means.
3. **Acceptance line 6, `-w` on the clock grep, is faithful only in part.**
   - It does stop the false hit on C-2a's `ForSystemTimeAsOf`.
   - But under `-w` a match must also end at a non-word character, so
     `thread::` can no longer match its usual forms. Tested: `grep -nwE` finds
     neither `std::thread::spawn(…)` nor `thread::sleep(d)`, and finds
     `use std::thread::{self};`.
   - So the line no longer checks Limit 3's "no thread".
   - I checked Limit 3 directly instead (no `-w`, over `src/priv.rs`,
     `src/reuse.rs`, the three test files and the added lines in `src/` and
     `tests/support/`). It holds. The only hit was "ope*rand*s" in a doc
     comment.
   - For the orchestrator, for cards that copy the line: keep `-w` for the
     word alternatives and grep `thread::` without it, or anchor the start
     only, e.g. `grep -rnE '(^|[^[:alnum:]_])(std::time|Instant|SystemTime|std::env|thread::)'`.
     Not a defect of this card's code.
4. **Ruling E1 is faithful.**
   - §6 gives `r2` no USAGE on `s2`, and §5.3 checks a named schema's USAGE
     at binding.
   - PG 17.11 gives 42501 `permission denied for schema s2`, with the caret on
     the FROM item (impl x3.out, X6).
   - The doc's own pair, §2.4 as `postgres`, still binds
     (`tests/bind_names.rs:210`).
   - The file differs by exactly the two lines that Acceptance line 8 counts.
5. **Limit 1's additions are faithful and mechanical.**
   - `src/bind/dml.rs`: the one `BoundStatement` literal names the new field
     (+3 lines).
   - `src/error.rs`: the two 42501 variants Limit 2 allows ("no new variant
     unless a message needs it").
6. **Rule e over parenthesized set-operation arms is faithful as an interim.**
   PG 17.11 refuses the shape with 0A000 (x3.out, X1/X2). C-2a binds it, and
   that is C-2a-F6(b). While it binds, recording its lock is §5.1's "each
   relation it locks" and fails safe.

## Code review (sweep over every changed function)
- **`priv.rs`.** I swept every function: `record`, `check`, `holds`,
  `dml_target`, `relation_mut`, `select_column`, `select_copy`,
  `compared_columns`, `comparison_columns`, `called_function`,
  `for_each_query`, `visit_query`, `visit_parenthesized`, `visit_subqueries`.
  - Rules a–g match Work 1.
  - `check` reads only its `role` argument and the record, which holds no
    role (P2). It has no exemption branch (Limit 5): the double's `postgres`
    answers through the same `privilege` and `usage` calls.
  - `holds` is §5.2's rule over the primitive (P3).
  - The comparison-column exclusion is address based. It adds nothing that
    rule c does not add, and it hides no read.
  - `UsingCopy::Merged` is left to the inner join's own entry. The probe
    confirmed this on nested USING and NATURAL chains, and a non-merged join
    column comes out as `Column { rte, attno }`.
- **`reuse.rs` `still_valid`.** Path equality and version equality.
- **`bind/name.rs` `resolve_target` / `schema_with_usage`.**
  - USAGE comes after the database check and the schema's existence, and
    before the lookup inside the schema (Work 3).
  - One place serves relations, functions, operators and types.
  - INSERT, UPDATE, DELETE and subqueries naming `ps.x` are denied as `r1`.
- **`bind/mod.rs` `bind`.** One call to `record` at the end. No `privilege`
  call anywhere under `src/bind/`.
- **`error.rs` `parts`.** All three 42501s.
- **The double** (`privilege`, `fixture_grants`, `changed`,
  `revoke_relation`, `grant_relation`, `revoke_function_from_public`,
  `revoke_usage`, `relation_columns`, `relation_key`, `binder_input`,
  `relation_id`). The four grant fixes are right and needed:
  - PUBLIC holds EXECUTE unless revoked;
  - a column grant answers the no-column call no;
  - `ps.x`-style keys are found;
  - r9 holds SELECT on `ps.x` (§6).
- **Crate rules.** No `unsafe`. No non-test `unwrap`, `expect` or `panic!`:
  the only two `panic!`s are in the double. Docs are on every pub item. No
  concurrency.
- **D-3's sentence.** It says `BoundStatement` "stores no role", but C-2a's
  `BoundStatement.role` exists. P2 still holds, because `check` takes the
  record, a role and the catalog, never the statement. NIT (card text).
- **Probes.** Recorded correctly, as unmutated-code probes showed:
  - reads in ON, GROUP BY, HAVING and ORDER BY;
  - IN lists and simple CASE, each bound as an OR of `=` or as `=` nodes;
  - IS DISTINCT FROM and NULLIF;
  - set-operation arm casts;
  - VALUES rows, LIMIT, RETURNING and SET subqueries;
  - correlated references.

  Whole-row references fail closed (42703).
- **Open points T-3, T-4, T-5, observed on PG 17.11** (gate's
  `pg/g2.sql`/`g2.out`). Each matches the pinned rows.
  - T-3: as `r1`, `SELECT * FROM pt, t` → `permission denied for table pt`;
    `… FROM t, pt` → `… t`; `SELECT f1() FROM t` → `… t` (relations before
    functions).
  - T-4: `SELECT * FROM t AS x` and `… FROM public.t` → `… table t`.
  - T-5: `SELECT * FROM ps.nosuch` → `permission denied for schema ps`
    (USAGE before existence).

## Security hunt: statements whose record misses a read or a call
Observed on PG 17.11 (pinned image, through `nb-podman`, network off;
`~/.cache/nv3-review/gate-C-2b/pg/g1.sql`, `g1.out`). The record and
`check` were run on a fresh extract (`probes/gate_probe*.out`). In each case
below, PG denies and this tree's `check` passes.

- **R-1. `x op ANY|ALL (array)` drops its array.**
  - Cause: `bind/expr.rs` `quantified` binds the array, takes its element
    type, discards it, and builds `Head::Quantified` over `vec![left]`.
  - The record misses every read and call inside the array:
    - as `r1`, `SELECT a FROM pt WHERE a = ANY (ARRAY[b])`,
      `… a = ALL (ARRAY[b, 1])` and `SELECT a = ANY (ARRAY[b]) FROM pt`: PG →
      `permission denied for table pt`. Here `pt`'s set is `{1}`, and the
      check passes.
    - `SELECT a FROM pt WHERE a = ANY (ARRAY[f1()])`: PG →
      `permission denied for function f1`. Here `f1` is not recorded, and the
      check passes.
  - Not observed, by the same cause: `ARRAY[(SELECT a FROM t LIMIT 1)]`
    leaves `t` with an empty set and drops LIMIT's `int8`.
- **R-2. UPDATE … FROM and DELETE … USING drop their joins' ON and USING.**
  - Cause:
    - `BoundUpdate.from` and `Delete.using` are `Vec<usize>`;
    - `bind_update` and `bind_delete` keep only `bound.rte` and pass the
      `Item`, whose `joins` hold the ON conditions and comparisons, to
      `add_item`;
    - `pop_level` then drops them.
  - The record misses their reads and calls. As a role with SELECT, UPDATE
    and DELETE on `t`, SELECT on `u` and SELECT on `pt (a)`:
    - `UPDATE t SET b = 'x' FROM u JOIN pt ON u.a = pt.b WHERE t.a = u.a`
      and `DELETE FROM t USING u JOIN pt ON u.a = pt.b WHERE t.a = u.a`: PG →
      `permission denied for table pt`. Here `pt`'s set is `{}`, and the
      check passes.
    - `UPDATE t SET b = 'x' FROM u JOIN pt ON f1() = 1 WHERE t.a = u.a`: PG
      → `permission denied for function f1`. Here it passes.
    - The control `… ON u.a = pt.a …` runs on PG.
    - The same join in a SELECT is recorded and denied correctly.
  - The USING equality of `UPDATE t SET b = 'x' FROM u JOIN pt USING (a)` is
    missing too, although §5.1 records it.
    - With `int4eq` revoked, PG 17.11 ran this one: its plan was a merge
      join, and merge clauses are not EXECUTE-checked. So this part has the
      doc's rule as its witness, not a PG denial.
- **Attribution.**
  - Both causes are in C-2a's code, and they break C-2a's D-6 ("the bound
    statement … holds every fact §5.1 will name … for each column reference
    its range-table entry …; for each operator call its implementing
    function").
  - C-2b's `record` cannot recover what the statement no longer holds, and
    this card may not edit those files.
  - Neither shape has a pair in §5.2, which is why neither the C-2a gate nor
    this card's tests met them (C-2-SPEC-3-F3).
  - → C-2b-F1. Security, blocking for C-5 and C-6.

## Held-back pairs
- **The r7 hold is narrow and commented.** Exactly two §5.2 pairs wait:
  `… DO UPDATE SET b = t.b || 'y'` and `… SET b = 'z' WHERE t.c > 0`, each
  42P01 at binding here (fails closed). Both test headers say so, and so does
  the r7 row in `t_priv_check`.
- **It hides no C-2b defect.**
  - Method: a scratch in-crate test bound the `excluded.b` and `excluded.c`
    forms, repointed those references at the INSERT target, and called
    `record`.
  - It gave `t`: SELECT {a, b} / {a, c}, INSERT {a, b}, UPDATE {b}, with
    `textcat` / `int84gt`. That is what the headers expect.
  - `check` as `r7` gave the doc's `permission denied for table t`.
- **The arm-lock rows are narrow and commented.** They run only while the
  binder binds the shape (`if let Ok`), and they bind today. They pass as
  written.

## Mutation evidence
- **Method** (FAST-TRACK §3: one pristine target, then per row):
  - a fresh `git archive 55b6293f nucleus/v2 nucleus/v3 | tar -x -m`
    extract;
  - a copy of the pristine target, with nucleus-sql's artifacts deleted;
  - every anchor patched exactly once, after a dry check of all anchors
    against the commit;
  - `cargo test -p nucleus-sql --no-fail-fast --test priv_record --test
    priv_check --test bind_reuse`, plus `bind_names` for row 15;
  - up to 6 rows at once.
- **Trust check.** A run counts only if cargo compiled nucleus-sql from that
  row's extract, and every row did.
- **Control.** The unpatched control passed.
- **Revert.** Extracts and target copies were deleted after each row. No
  mutant ever touched the worktree.
- **Logs.** `~/.cache/nv3-review/gate-C-2b/mut/m*.log`.

| # | Mutant | Result: the named pair, as it failed |
|---|---|---|
| 1 | PRIV-RETURNING-UNRECORDED | caught: as r3 `INSERT INTO np VALUES (1) RETURNING a` expected Denied, found Ok |
| 2 | PRIV-LOCK-UNRECORDED | caught: as r3 `SELECT a FROM t FOR UPDATE` |
| 3 | PRIV-USING-UNRECORDED | caught: as r5 `SELECT d FROM t JOIN u USING (a)` |
| 4 | PRIV-USING-LEFT-UNRECORDED | caught: as r5m `… JOIN u USING (a)` and `… NATURAL JOIN u` |
| 5 | PRIV-ARBITER-UNRECORDED | caught: as r6 `… ON CONFLICT (a) DO NOTHING` |
| 6 | PRIV-EXCLUDED-UNRECORDED | caught: as r7 `… DO UPDATE SET b = excluded.b` |
| 7 | PRIV-UPSERT-UPDATE-UNRECORDED | caught: as r8 `… DO UPDATE SET b = excluded.b` |
| 8 | PRIV-DEFAULT-COL-UNRECORDED | caught: as r10 `INSERT INTO t(a, b) VALUES (9, DEFAULT)` |
| 9 | PRIV-WHERE-UNRECORDED | caught: as r10 `UPDATE t SET a = 1 WHERE c = 0`; as r14 `DELETE FROM t WHERE c = 0` |
| 10 | PRIV-OPFUNC-UNRECORDED | caught: int4pl revoked, as r1 `SELECT a + 1 FROM pt` |
| 11 | PRIV-AT-BIND-ONLY | caught: `EXECUTE pp, after the REVOKE` (check Ok; bind checks as the binding role) |
| 12 | PRIV-BIND-ROLE | caught: `EXECUTE pq` bound as postgres, checked as r1, found Ok |
| 13 | PRIV-ANY-COLUMN | caught: as r1 `SELECT * FROM pt` |
| 14 | PRIV-EMPTY-SET-PASSES | caught: as r3 `SELECT count(*) FROM np` |
| 15 | USAGE-UNCHECKED | caught: as r1 `SELECT * FROM ps.x` (also t_bind_names E1 and t_bind_reuse r9) |
| 16 | PATH-NOT-REBOUND | caught: t_bind_reuse q4, "not under s2, public" (first failing assertion) |
| 17 | USAGE-NOT-REBOUND | caught: t_bind_reuse r9, "after the REVOKE" |
| 18 | PRIV-USING-EQ-UNRECORDED | caught: int4eq revoked, as r2 `SELECT * FROM t JOIN u USING (a)` |
| 19 | PRIV-MERGED-CAST-UNRECORDED | caught: int8 revoked, as r2 `SELECT a FROM u LEFT JOIN (SELECT c AS a FROM t) v USING (a)` |
| 20 | PRIV-LOCK-TOP-ONLY | caught: as r3 `SELECT * FROM (SELECT a FROM t) s FOR UPDATE` |
| G1 | ON-READS-UNRECORDED (rule b skips references bound in a JOIN ON clause) | **UNCAUGHT**: no pair reads a column in ON |
| G2 | GROUP-HAVING-ORDER-UNRECORDED (rule b skips GROUP BY, HAVING, ORDER BY references) | **UNCAUGHT**: no pair reads a column there |
| G3 | CHECK-DELETE-SKIPPED (check never asks DELETE) | caught: as r3 `DELETE FROM np` |
| G4 | REUSE-NEWER-VERSION-VALID (`>=` for the version) | caught: t_bind_reuse r9 |
| G5 | HOLDS-SET-DROPS-LAST (a non-empty set checked without its last column) | caught: as r1 `SELECT * FROM pt` |

G1 and G2 are test gaps, not code defects. The unmutated code records those
reads, and PG 17.11 denies them as the record does (gate's `g1.out` and
`g3.out`; see C-2b-F2). The implementer's 20/20 claim is confirmed
independently.

## Host smoke
The card has no `## Host smoke` section: no line starts a container. The gate
ran nothing under that rule. My own PG 17.11 probes went through
`bench/nbench/bin/nb-podman` (`systemd-run` wraps podman only), network off.
The card's code calls no `systemd-run` and touches no bus socket.

## NITs
- NIT: the runner's four commit subjects (`nucleus v3: C-2b the …`) and their
  missing GLM trailer. Disclosed.
- NIT: the double's `relation_columns` walks a `HashMap` and matches by
  suffix. On a table-level grant, `revoke_relation(_, "t" | "s2.t", …)` can
  take its columns from the wrong `t`, in an order that varies per process.
  No current pair reaches it: the one column REVOKE is of a column grant.
  Key it by schema and name before a pair needs it.
- NIT: D-3's "BoundStatement stores no role" (above).
- NIT (card template): Acceptance line 6's `-w` (amendment 3 above).

## Follow-ups
- **C-2b-F1 (binder, security, risk tier R; must merge before any card calls
  `privileges::check`, i.e. before C-5's EXECUTE and C-6's reuse).** The
  bound statement keeps two kinds of expression it now drops (C-2a's D-6).
  It may batch with C-2a-F4 and F6, which touch the same files, gated R.
  1. `bind/expr.rs` `quantified`: keep a non-subquery ANY/ALL operand as the
     node's second argument, and update what reads `Head::Quantified`.
  2. UPDATE … FROM and DELETE … USING: keep their items' joins, with ON
     conditions and USING comparisons (e.g. as `FromItem`s), and visit them
     in `for_each_expr`, `push_query_roots` (or its statement-level twin) and
     C-2b's `for_each_query` and `compared_columns`.
  3. Add the R-1 and R-2 pairs to `t_priv_check`, as observed on 17.11, and
     their records to `t_priv_record`, including `int4eq` for
     `UPDATE t SET b = 'x' FROM u JOIN pt USING (a)`.
  4. Add mutants ARRAY-OPERAND-DROPPED and DML-FROM-JOIN-ON-DROPPED, each
     killed by its pair.
- **C-2b-F2 (tests).** `t_priv_check` and `t_priv_record` have no pair that
  reads a column in a JOIN ON condition, GROUP BY, HAVING or ORDER BY, so
  gate mutants G1 and G2 survive. Add these pairs, observed on 17.11 as `r5`
  (SELECT on `t`, SELECT on `u (d)`), and their records, and name G1 and G2
  as the mutants they kill:
  - `SELECT d FROM t JOIN u ON t.a = u.a` → `permission denied for table u`;
  - `SELECT d FROM t LEFT JOIN u ON u.a > 0` → the same;
  - `SELECT d FROM u ORDER BY a` → the same;
  - `SELECT count(*) FROM u GROUP BY a` → the same;
  - `SELECT count(*) FROM u HAVING max(a) > 0` → the same;
  - the controls `SELECT d FROM t JOIN u ON true` and
    `SELECT count(*) FROM u HAVING count(*) > 0` run.

  May ride with C-2b-F1.
- **C-2-SPEC-3-F3 (spec; or fold into C-2-SPEC-3-F2).** §5.2 has no pair for
  three of §5.1's read sites, so neither card's tests met the drops of R-1
  and R-2:
  - reads in ON, GROUP BY, HAVING and ORDER BY;
  - an ANY/ALL array operand's reads and calls;
  - a join inside UPDATE … FROM or DELETE … USING (its ON reads and calls,
    its USING equality).

  Add the gate's observed pairs (`pg/g1.out`, `g3.out`). Also add to §8,
  beside O-8: with EXECUTE on `int4eq` revoked from PUBLIC, PG 17.11 runs
  `UPDATE t SET b = 'x' FROM u JOIN pt USING (a)`, because a merge join's
  clause is not EXECUTE-checked. §5.1 still records the equality, stricter
  than PG, as O-8 says of calls a plan drops.
