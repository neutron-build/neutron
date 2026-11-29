Card: C-2c
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: claude-code review subagent, T3 delegated task (C-2c P gate, risk tier R, effort max), parent thread 45584af2-e651-490e-862c-3402320cffa3
Date: 2026-11-29
Gate-exit: GATE EXIT=0
Commit: 4251771f8b1622a630bc4074bcd557835390ffbe
Mutants: TYPMOD-MODIFIER-WRAPS -> t_bind_types, TYPMOD-COUNT-NOT-ALLOWED -> t_bind_types, X2 HAVING-AFTER-AGGREGATES -> t_bind_surface, UPSERT-TARGET-UNNAMED -> t_bind_types+t_priv_record+t_priv_check, ARM-LOCK-BOUND -> t_bind_surface+t_priv_check, ARRAY-OPERAND-DROPPED -> t_priv_record+t_priv_check, DML-FROM-JOIN-ON-DROPPED -> t_priv_record+t_priv_check, G1 ON-READS-UNRECORDED -> t_priv_record+t_priv_check, G2 GROUP-HAVING-ORDER-UNRECORDED -> t_priv_record+t_priv_check, gate's own Y1 ARM-LOCK-ALWAYS-LEFTMOST -> UNCAUGHT (C-2c-F5), gate's own Y2 DML-JOINS-UPDATE-ONLY -> t_priv_record+t_priv_check, gate's own Y3 TYPMOD-INT32-BOUND-U32 -> UNCAUGHT (C-2c-F5), gate's own Y4 FOR-EACH-QUERY-DML-JOINS-SKIPPED -> UNCAUGHT (C-2c-F5), gate's own Y5 DML-JOINS-NOT-VISITED -> t_priv_record+t_priv_check, gate's own Y6 TYPMOD-COUNT-BEFORE-INT32 -> UNCAUGHT (C-2c-F5), gate's own Y7 ARM-LOCK-RIGHT-ONLY -> t_bind_surface+t_priv_check, verdict C-2b's rows 1-20 and G3-G5 re-applied on this tip -> all 23 caught (table below)
Followups: C-2c-F1, C-2c-F2, C-2c-F3, C-2c-F4, C-2c-F5, C-2-SPEC-3-F2, C-2-SPEC-3-F3

## Summary
The card's own work is correct and complete as the card states it. All
nine card mutants die on the pairs the card names. The fresh-gate run is
green.
- **C-2b-F1** is delivered as specified. Verdict C-2b's R-1 and R-2
  statements (A1–A5, J1–J7) are recorded and denied as PG 17.11 denies
  them, with their pairs and records, and ARRAY-OPERAND-DROPPED and
  DML-FROM-JOIN-ON-DROPPED are killed.
- **C-2b-F2**, **C-2a-F6** and **C-2a-F4** are delivered too, with two
  corners of 17.11 the card's text got wrong (C-2c-F2, C-2c-F3).

**But C-5 and C-6 stay blocked.** The security hunt found two more places
where the bound statement drops what §5.1 records. In each, `check` passes
a statement PG 17.11 denies (observed on both sides):
- a parenthesized join on the right side of a join, in SELECT and in
  UPDATE … FROM and DELETE … USING;
- the coercion PG applies to an ANY/ALL array.

The first is in card C-2a's `bind_join`, which this card's Limit 1 kept
out of reach. The second is the card's own D-4 ("the bound array"),
implemented as written. Both go to follow-up **C-2c-F1** (tier R), on the
precedent of verdict C-2b, where drops in code outside the card became
C-2b-F1 rather than a REWORK.

Nothing calls `check` yet, so merging opens no path. The merge strictly
improves the record. **C-2c-F1 must merge before any card calls
`privileges::check` (C-5's EXECUTE, C-6's reuse); it takes over the block
C-2b-F1 held.**

## Gate run
- **Extract.** The scaffold's `fresh-gate.sh` and `git-env.sh` came through
  GATE-PROMPT step 1's shallow `--no-local` clone (no replace objects, no
  graft file, hooks path /dev/null). The scaffold id was
  b40c8fc931b24dde1ffc126ddc91bd48aa6b3356. No EXTRACT FAILED.
- **Command.** `cd ~/Workspace/neutron-v3 && PATH=$HOME/.cargo/bin:$PATH
  CARGO_TARGET_DIR=$HOME/.cache/nv3-target/gate-C-2c systemd-run --user
  --scope --quiet -p CPUWeight=10000 -- bash $fg/fresh-gate.sh
  4251771f8b1622a630bc4074bcd557835390ffbe`. stdout and stderr were
  captured to separate files.
- **Output:**

      fresh-gate: commit 4251771f8b1622a630bc4074bcd557835390ffbe
      fresh-gate: base b40c8fc931b24dde1ffc126ddc91bd48aa6b3356
      fresh-gate: checks passed (5145 files hashed in 1.57 s)
      fresh-gate: 2 file(s) matched through their eol conversion
      STEP test EXIT=0 / clippy EXIT=0 / fmt EXIT=0 / deny EXIT=0 / wasm32 EXIT=0 /
      core-paths-selftest EXIT=0 / enforcement-tests SKIPPED (no scripts/ or tools/ change) / api-surface EXIT=0
      GATE EXIT=0

- **Tests.** 101 `test result:` lines, all ok: 1,150 passed, 0 failed, 1
  ignored. The ignored one is the tree's only `#[ignore]`, the measurement
  test in `spikes/e1-mvcc/tests/cost_profile.rs`.
- **Clean run.** No known load row, zombie row or SIGTERM appeared, so there
  was no re-run. The script's stderr was empty, and `$fg` was removed
  afterwards.

## Scope, base, trial merge
- **Scope.** `git diff nucleus/v3-scaffold...4251771f --stat` lists the 11
  files of Touch only, all under `nucleus/v3/crates/nucleus-sql/` (+764
  −165). No protected path is touched, and nothing else changed.
- **Base.** 01375173, C-2b's merge (pass 212). `docs/C-2-binder.md` is
  draft 3 (date-normalised sha256 4551133d…f4f4).
- **Trial merge.** The scaffold is now b40c8fc9, which adds A-4a-C. Its
  delta since 01375173 is `nucleus-store` and `verdicts/A-4a-C.md` only.
  `git merge-tree --write-tree nucleus/v3-scaffold card/v3-C-2c` exits 0
  (tree ca897e4d), with no conflict.
- **Commits.** Three commits, each with the GLM trailer.

## Acceptance (fresh `--no-local` clone of 4251771f, lines run verbatim)
- Lines 3 and 5–9 pass (rc 0). Line 5 prints
  `api-surface: 29 file(s) clean`.
- Lines 1, 2 and 4 passed in each of the runner's three attempts, and the
  fresh-gate's test, clippy and fmt steps cover them (all EXIT=0). Line 10
  is the fresh-gate run.
- **Line 3, the runner's FAIL, is not a defect of the work.**
  - `tools/run_card.py` lines 2099–2100 fail any Acceptance line that
    contains `cargo test` whose output has no `test result: ok. N passed`
    with N ≥ 1.
  - Line 3 only lists tests. Cargo's stdout goes into `$l` and its stderr to
    /dev/null, so the line prints nothing by construction. On the clone it
    gave rc 0 with 0 bytes of output.
  - The worker's attempt logs carry the runner's text: "no tests ran: a
    cargo test acceptance command must run at least one test".
  - C-2b's identical line-3 failure has the same cause.
  - Remedy (orchestrator, tooling): end the template's line 3 with a real
    test run, as card C-2a's does, or exempt `-- --list` lines in the
    runner. NIT, below.

## The card as a card (faithfulness to its sources)
- **The sources are quoted verbatim.**
  - C-2a-F4: verdict C-2a's findings (a) and (b), its follow-up and X2.
  - C-2a-F6: the QUEUE row.
  - C-2b-F1 and C-2b-F2: verdict C-2b's R-1, R-2 and follow-up texts.
  - Work 1–7 carry each item. The Status line's rulings 1–3 are applied:
    the typmod outcomes on the C-2a gate's observations; R-2 as `r1` with
    four whole-relation GRANTs; the USING `int4eq` denial by §5.1 and §8
    O-8.
- **T-10 holds.** On the relations these statements touch, `r1` plus the
  four GRANTs is exactly `g1`. J1–J7 come out on the double as on 17.11 as
  `g1`.
- **Three statements in the card are not right against 17.11.** None is a
  misquote; each is an unobserved extrapolation.
  1. Work 1 (iii) puts `interval` among the types whose wrong count is
     22023 `invalid type modifier`. Verdict C-2a's follow-up says so too,
     but that verdict observed varchar and time only. 17.11 differs for
     interval (C-2c-F2).
  2. D-4 and Work 4 keep "the bound array", that is, uncoerced. Neither
     source nor card considered the coercion PG applies to it, and 17.11
     EXECUTE-checks that coercion's function (C-2c-F1, item 2).
  3. Work 7's Record cell for `SELECT count(*) FROM u HAVING count(*) > 0`
     says `int4gt`. 17.11 gives `int84gt` (`pg_operator` `>`(int8, int4) →
     `int84gt`). The worker's row holds `INT84GT` and raised it (ESCALATE
     2): accepted.
- **Verdict C-2b's line "The same join in a SELECT is recorded and denied
  correctly"** holds for left-deep joins only (C-2c-F1, item 1).

## The worker's ESCALATEs (rulings)
1. **Runner line 3.** A tooling false positive, as above. Not a defect.
2. **Work 7's `int4gt` cell.** The worker is right: `int84gt`, observed on
   17.11.
3. **`SELECT 1::pg_catalog.numeric(2147483648, 2, 3)`.** 17.11 gives 22003
   `value "2147483648" is out of range for type integer`, as D-1 and this
   tip give it. `ArrayGetIntegerTypmods` reads every modifier before
   `numerictypmodin` counts them. D-1 stands.

## Code review (sweep over every changed function)
- **`types.rs`.**
  - `custom_type` keeps the order D-1 gives: non-plain or not-digits →
    0A000; none → bare; a type taking none → 42601 whatever the numbers;
    every number read as int32 (22003, text as written); then the count;
    then §3.1's rules.
  - `is_digits`, `typmod_int32` (by digits: over ten significant digits is
    out of range, no wider parse; leading zeros kept in the 22003 text, as
    17.11 does) and `typmod_scale` add no cast that can lose a bit. The only
    `as` the diff adds is the moved address cast in `priv.rs`.
  - The final `_` arm of `custom_type` and `typmod_scale`'s error branch are
    unreachable by reading (every oid that passes the guard is matched with
    any non-empty count). They fail closed (NIT).
- **`error.rs`.** `TypmodOutOfRange` has a doc and maps to "22003", with
  the 17.11 text. The `InvalidTypmod` doc is per the New block.
- **`expr.rs` `quantified`.** The array is `args[1]`, after the coerced
  left operand. The type, operator and resolution are unchanged, and a
  subquery operand is as at the base. Nothing in the crate reads
  `Head::Quantified`'s arguments by count (`called_function` matches the
  variant alone). The array is uncoerced, as D-4 says (C-2c-F1).
- **`statement.rs`.**
  - `Update.from` and `Delete.using` are `Vec<FromItem>`, with docs per the
    New blocks.
  - `for_each_expr` walks `dml_joins()`' ON and USING expressions with their
    subqueries, before the FROM subqueries.
  - `dml_joins` is empty for every other statement.
- **`dml.rs`.**
  - `bind_insert` keeps the target's `names`. `bind_conflict` registers
    them after `excluded` and pops the same count before `excluded`'s name
    and item. A failure in between fails the whole bind, so nothing stale
    survives.
  - Probes: `public.t.b` and `postgres.public.t.b` resolve. A correlated
    `(SELECT d FROM u WHERE u.a = t.a)` in SET resolves and is recorded
    (`t` {a}, `u` {a, d}). RETURNING, VALUES and a source query still give
    42P01, as Limit 6 says.
  - `bind_update` and `bind_delete` move each item's joins into its
    `FromItem` before `add_item`. Nothing reads a level item's `joins` after
    that (only `bind_join` and `bind_select_inner` do, for SELECT), and
    WHERE and RETURNING still bind over the item: `… RETURNING pt.b` is
    recorded.
- **`query.rs`.** `refuse_operand_lock` reads only the operand's own
  `locks`, through `Query` wrappers. It runs for the leftmost operand only
  when the chain has a step, and for each right operand before it is bound.
  On 17.11 and here alike: a nested set operation's arm is refused when that
  operation is bound (`SELECT a FROM t UNION ((SELECT a FROM u) UNION
  (SELECT a FROM t FOR UPDATE))`), and T-9's four shapes bind.
- **`priv.rs`.**
  - Only `compared_columns` and `for_each_query` change, plus the extracted
    `comparison_join_columns` with its body unchanged.
  - `record`'s rules a–g and `check` are untouched.
  - The DML-join extension of `compared_columns` hides nothing rule c does
    not record. That is why no mutant targets it: it would be equivalent.
- **Tests.**
  - The four tables keep every row. The only removals are the two "held
    back" headers and the r7 comment (Old blocks), plus the two conditional
    arm blocks Work 7 deletes.
  - The C-2b held-back pairs are re-enabled: T5 and T6 as `r7` in
    `t_priv_check`, with their records in `t_priv_record`.
  - Case counts, from the worker's RESULT: 116 → 122, 63 → 72, 62 → 83,
    85 → 111. No floor line changed in the diff.
- **Crate rules.** No `unsafe`, and no non-test `unwrap`, `expect` or
  `panic!` added. Docs are on every new pub item, and there is no
  concurrency. No `systemd-run`, bus socket or relay anywhere in the diff
  (rule 8).

## Security hunt
Method:
- Statements were bound, recorded and checked through the committed double
  on a `git archive` extract of the tip (`zz_gate_probe*.rs`, never
  committed), with the base 01375173 as a control.
- Every outcome named below was observed on PostgreSQL 17.11 (Debian
  17.11-1.pgdg13+2): the pinned image
  `postgres@sha256:2d2b8998…9e3`, through `bench/nbench/bin/nb-podman run
  --rm --network=none`, on a throwaway initdb with the §6 tables and roles
  the probes use.
- Scratch: `~/.cache/nv3-review/gate-C-2c/` (`probe/`, `pg/c2c.sql`,
  `pg/c2c.out`, `pg/c2c2.sql`, `pg/c2c2.out`).

**Found (C-2c-F1).** PG denies each of these; this tip's `check` passes it:
- **A parenthesized join on the right side of a join is dropped.**
  - Cause: `bind_join` builds the joined item with `joins: left.joins` and
    never keeps `right.joins`. So a nested join's ON condition, its USING
    comparisons and every read, call and lock under them leave the bound
    statement, at the base and at this tip alike.
  - As `g1n` (`g1`'s grants plus SELECT on `np`; on the double, `r1` with
    those five GRANTs):
    - N1 `SELECT 1 FROM t JOIN (u JOIN pt ON u.a = pt.b) ON t.a = u.a` →
      PG: `permission denied for table pt`. Here `pt` {}, and the check
      passes.
    - N2 `… (u JOIN pt ON f1() = 1) …` → PG: `permission denied for
      function f1`. Here `f1` is not recorded.
    - N3 `UPDATE t SET b = 'x' FROM u JOIN (np JOIN pt ON np.a = pt.b) ON
      u.a = np.a WHERE t.a = u.a`, and N4 (its DELETE … USING form) → PG:
      `permission denied for table pt`.
    - N7 (nested two deep) and N8 (`ON u.a = (SELECT b FROM pt LIMIT 1)`)
      → the same.
  - As `r3`: N9 `SELECT 1 FROM cp JOIN (t JOIN t t2 ON t.a = (SELECT a FROM
    t LIMIT 1 FOR UPDATE)) ON true` → PG: `permission denied for table t`.
    Here the lock is lost.
  - Controls behave the same on both sides: N1 with `ON u.a = pt.a` runs,
    and the left-nested `(u JOIN pt ON u.a = pt.b) JOIN t ON t.a = u.a` is
    denied. With EXECUTE on `int4eq` revoked, `SELECT 1 FROM t JOIN (u JOIN
    pt USING (a)) ON true` runs on PG by a merge join. Here it runs as well,
    but only because the equality is missing, where §5.1 records it.
- **An ANY/ALL array's coercion is dropped.**
  - PG's `make_scalar_array_op` coerces the array to the array type of the
    operator's right input, and EXECUTE is checked on the element cast.
  - As `r2` with EXECUTE on `numeric(integer)` revoked from PUBLIC, `SELECT
    1 FROM tv WHERE n = ANY (ARRAY[i])` and `… n = ANY (ARRAY[1, 2])` →
    PG: `permission denied for function numeric`. The plan shows `tv.n =
    ANY ((ARRAY[tv.i])::numeric[])`.
  - Here the record holds `numeric_eq` alone, and both pass.
  - `n IN (i)` and `i = ANY (ARRAY[n])` record `numeric` and are denied on
    both sides.

**Checked and correct here.**
- **Observed on 17.11, and the same here:**
  - A1–A5, and `a = ANY (ARRAY[(SELECT b FROM pt LIMIT 1)])` (T-12; now
    `pt` {b} and `int8`): each denied as on PG.
  - J1–J5, and J6/J7 by the doc's rule (T-11).
  - A lock in a subquery under a DML join's ON: `DELETE FROM t USING u JOIN
    pt ON u.a = (SELECT a FROM pt LIMIT 1 FOR UPDATE) WHERE t.a = u.a` →
    PG: `permission denied for table pt`. Denied here, but unpinned (Y4).
- **Checked on the crate only, recorded as §5.1's rules give.** Each is a
  variant of the observed pairs above:
  - ANY forms: SOME, a nested CASE in an array, ANY in an UPDATE's WHERE
    and in a DML join's ON;
  - DML items: NATURAL, LEFT, a comma-separated second item, a
    parenthesized FROM item, RETURNING over a joined item, and a subquery
    under a DML join's ON;
  - other expressions: VALUES in INSERT … SELECT, a scalar subquery in
    VALUES, a LIMIT subquery, IN lists, simple CASE, IS DISTINCT FROM,
    NULLIF, EXISTS, aggregates, and a correlated subquery in DO UPDATE SET.
- Row constructors, subscripts and functions in FROM are refused (but see
  C-2c-F4's ROW item).

**Found, not privilege (C-2c-F4).** `bind_array` binds its elements in
`Clause::SelectList` whatever the clause. So an aggregate inside `ARRAY[…]`
passes the placement check:
- `SELECT 1 FROM t WHERE 1 = ANY (ARRAY[count(*)])` and `SELECT 1 FROM t
  JOIN u ON 1 = ANY (ARRAY[count(*)])` bind here. PG: 42803 `aggregate
  functions are not allowed in WHERE` (or `… in JOIN conditions`).
- With D-4, the array, and the aggregate in it, now stay in the bound
  statement.

## PG 17.11 observations the card asked for (For the gate)
All statements were run as `postgres` unless a role is named.

**Typmods.**
- T1–T4 as the card says.
- T-3 (a): `"varchar"`, `"time"`, `"timestamp"`, `"timestamptz"` and
  `"interval"`, each `(2147483648)` → 22003. Here too.
- T-3 (b): `"timestamp"(1,2)` and `"timestamptz"(1,2)` → 22023 `invalid
  type modifier`, here too. But `'1 day'::"interval"(1,2)` → 22023
  `invalid INTERVAL type modifier`, where this tip gives `invalid type
  modifier` (C-2c-F2).
- T-3 (c): `'x'::"varchar"(1, 2147483648)` → 22003. Here too.
- T-3 (d): `1::pg_catalog.int4(2147483648)` → 42601. Here too.
- Leading zeros: `"varchar"(000000000002147483648)` → 22003 naming the
  text as written. Here too.

**Quoted interval, beyond the card.** 17.11's `intervaltypmodin` takes the
first modifier as the range bitmask and the second as the precision:

| Statement | PG 17.11 | Here |
|---|---|---|
| `"interval"(32767, 3)` | `interval(3)` | 22023 `invalid type modifier` |
| `"interval"(32767, 7)` | WARNING `INTERVAL(7) precision reduced to maximum allowed, 6`; `interval(6)` | 22023 `invalid type modifier` |
| `"interval"(1,2,3)` | 22023 `invalid INTERVAL type modifier` | 22023 `invalid type modifier` |
| `"interval"(3)` | 22023 `invalid INTERVAL type modifier` | binds `interval(3)` (base: the same) |
| `'1 year 2 days'::"interval"(6)` | `interval year to month`, value `1 year` | `interval(6)` (base: the same) |
| `"interval"(32767)` | plain `interval` | WARNING; `interval(6)` (base: the same) |

**Arms.**
- S1–S9 as the card says.
- T-6: `(SELECT a FROM t FOR SHARE) UNION (SELECT a FROM u FOR UPDATE)` →
  `FOR SHARE …` (the leftmost operand's word), and `(SELECT a FROM t) UNION
  (SELECT a FROM u FOR SHARE)` → `FOR SHARE …`. Here too.
- T-7:
  - `(SELECT zz FROM t FOR UPDATE) UNION SELECT a FROM u` → 0A000;
  - `(SELECT a FROM t) UNION (SELECT zz FROM u FOR UPDATE)` → 0A000;
  - `(SELECT zz FROM t) UNION (SELECT a FROM u FOR UPDATE)` → 42703.

  Here too, all three.
- T-9: all four shapes bind. Here too, each probed, `SELECT * FROM
  ((SELECT a FROM t FOR UPDATE)) s` included.
- **Differs (C-2c-F3).** 17.11 checks a set operation's own clause before
  any operand:
  - `(SELECT a FROM t FOR SHARE) UNION SELECT a FROM u FOR UPDATE` → `FOR
    UPDATE is not allowed with UNION/INTERSECT/EXCEPT`. The base gave that.
    This tip gives `FOR SHARE …`: the arm's clause is now refused while the
    body is bound, before `check_lock` reads the top one. A message-only
    regression on an error path (0A000 either way).
  - `(SELECT zz FROM t) UNION SELECT a FROM u FOR UPDATE` → the 0A000. The
    base and this tip give 42703, card C-2a's order.

**Target by name (T-5).**
- PG binds `INSERT INTO t VALUES (2) RETURNING t.a` (it failed only at
  execution, with 23505) and `… DO UPDATE SET b = t.b RETURNING t.a` (it
  ran).
- `INSERT INTO t VALUES (t.a)` → 42P01 `invalid reference to FROM-clause
  entry for table "t"`, with a DETAIL.
- Here all three give 42P01 `missing FROM-clause entry for table "t"`, as
  at the base (Limit 6). This fails closed and the doc is silent: for
  C-2-SPEC-3-F2.

## Mutation evidence
**Method** (FAST-TRACK §3), my own runner
(`~/.cache/nv3-review/gate-C-2c/mut/gate_mutants_c2c.py`):
- one fresh `git archive 4251771f nucleus/v2 nucleus/v3 | tar -x -m`
  extract per row;
- every anchor patched exactly once;
- a copy of a pristine target, with nucleus-sql's artifacts deleted;
- only the named test binaries, with `--no-fail-fast`;
- 6 rows at once.

**Checks.**
- A run counts only when cargo compiled nucleus-sql from that row's
  extract. Every row did, and none failed to build.
- Controls: a pristine pass before the batch and another after it, both on
  all six binaries, both green.
- Extracts and target copies were deleted after each row. No mutant touched
  the worktree.
- Logs: `mut/m*.log`.

| # | Mutant | Result: the named pair, as it failed |
|---|---|---|
| 1 | TYPMOD-MODIFIER-WRAPS (u64 reading, `*s as i64`) | caught: t_bind_types, T1 binds `numeric(5,-1)` (T2 after it) |
| 2 | TYPMOD-COUNT-NOT-ALLOWED | caught: t_bind_types, T3 (42601 for 22023) |
| 3 | X2 HAVING-AFTER-AGGREGATES | caught: t_bind_surface, S1 |
| 4 | UPSERT-TARGET-UNNAMED | caught: t_bind_types T5 (42P01); t_priv_record; t_priv_check T5, T6 as r7 |
| 5 | ARM-LOCK-BOUND | caught: t_bind_surface S2 binds; t_priv_check, the five r3 rows |
| 6 | ARRAY-OPERAND-DROPPED | caught: t_priv_check A1–A4 as r1 (Ok for Denied); t_priv_record A1–A4 |
| 7 | DML-FROM-JOIN-ON-DROPPED | caught: t_priv_check J1, J2, J3, J6, J7; t_priv_record J1–J4, J6, J7 |
| 8 | G1 ON-READS-UNRECORDED | caught: t_priv_check F2's two ON pairs as r5, and J1, J2, J5; t_priv_record |
| 9 | G2 GROUP-HAVING-ORDER-UNRECORDED | caught: t_priv_check, the three r5 pairs; t_priv_record |
| Y1 | ARM-LOCK-ALWAYS-LEFTMOST (the leftmost check also runs with no set operation) | **UNCAUGHT**: no row binds `(SELECT a FROM t FOR UPDATE)` or `SELECT * FROM ((SELECT a FROM t FOR UPDATE)) s` (T-9) |
| Y2 | DML-JOINS-UPDATE-ONLY (a DELETE's USING joins are not walked) | caught: t_priv_check J2, J7; t_priv_record |
| Y3 | TYPMOD-INT32-BOUND-U32 (a modifier up to u32::MAX is read) | **UNCAUGHT**: no row holds 2147483648 to 4294967295 (T-3 (a)) |
| Y4 | FOR-EACH-QUERY-DML-JOINS-SKIPPED (rule e misses subqueries under a DML join) | **UNCAUGHT**: no row locks inside a DML join's ON (T-12) |
| Y5 | DML-JOINS-NOT-VISITED (`for_each_expr` skips the DML joins) | caught: t_priv_check J1–J3, J6, J7; t_priv_record |
| Y6 | TYPMOD-COUNT-BEFORE-INT32 (a wrong count refused before the numbers are read) | **UNCAUGHT**: no row has a wrong count with a number past int4 (T-3 (c), ESCALATE 3) |
| Y7 | ARM-LOCK-RIGHT-ONLY (the leftmost operand's clause not refused) | caught: t_bind_surface S3; t_priv_check |

The card's suggested PRIV-TARGET-READ-UNRECORDED, ARM-LOCK-LEFTMOST-ONLY
and DML-FROM-JOIN-NOT-VISITED are the worker's (caught). Y5 is the third,
re-run here.

**Verdict C-2b's rows, re-applied on this tip**, as the card asks (the
record's code changed in two helpers). All 23 were caught:
- 1 PRIV-RETURNING-UNRECORDED, 2 PRIV-LOCK-UNRECORDED, 3
  PRIV-USING-UNRECORDED, 4 PRIV-USING-LEFT-UNRECORDED, 5
  PRIV-ARBITER-UNRECORDED, 6 PRIV-EXCLUDED-UNRECORDED, 7
  PRIV-UPSERT-UPDATE-UNRECORDED, 8 PRIV-DEFAULT-COL-UNRECORDED, 9
  PRIV-WHERE-UNRECORDED, 10 PRIV-OPFUNC-UNRECORDED, 18
  PRIV-USING-EQ-UNRECORDED, 19 PRIV-MERGED-CAST-UNRECORDED and 20
  PRIV-LOCK-TOP-ONLY → t_priv_check + t_priv_record.
- 11 PRIV-AT-BIND-ONLY → t_bind_reuse + t_priv_check + t_priv_record.
- 12 PRIV-BIND-ROLE, 13 PRIV-ANY-COLUMN, 14 PRIV-EMPTY-SET-PASSES, G3
  CHECK-DELETE-SKIPPED and G5 HOLDS-SET-DROPS-LAST → t_priv_check.
- 15 USAGE-UNCHECKED → t_bind_names + t_bind_reuse + t_priv_check.
- 16 PATH-NOT-REBOUND, 17 USAGE-NOT-REBOUND and G4
  REUSE-NEWER-VERSION-VALID → t_bind_reuse.

The worker's 9/9 is confirmed independently.

## Host smoke
The card has no `## Host smoke` section (no line starts a container), so
nothing ran under that rule. My PG 17.11 observations went through
`bench/nbench/bin/nb-podman` (`systemd-run` wraps podman only), with the
network off. The card's code calls no `systemd-run` and touches no bus
socket.

## NITs
- NIT (tooling): the runner's "no tests ran" rule fails Acceptance line 3
  by construction (above). It affects every card that copies C-2b's line 3.
- NIT: Work 7's `int4gt` cell (the card), corrected in the row by the
  worker.
- NIT: commit 4251771f's message keeps a self-correcting sentence ("is
  `int84eq`... no: `int84gt`"). Disclosed by the worker.
- NIT: the unreachable arms in `custom_type` and `typmod_scale` return
  `BindError::NoStatement(usize::MAX)`. This is house style (`bind_leaf`
  does the same) and fails closed.
- NIT: the card's anchors for mutant rows 3 and 8 are indented four spaces
  deeper than the file. The worker noted it; the gate used the file's
  indentation.
- NIT: `priv.rs` `visit_parenthesized`'s doc still speaks of an arm's
  locking clause being recorded. It is conditional, still true of the
  record, and not an Old block (Limit 9).

## Follow-ups
- **C-2c-F1 (binder, security, risk tier R; must merge before any card
  calls `privileges::check`, i.e. before C-5's EXECUTE and C-6's reuse; it
  takes over C-2b-F1's block).** The bound statement keeps two things it
  now drops. It touches card C-2a's `bind/query.rs` and this card's
  `bind/expr.rs`, gated R.
  1. **`bind_join`.** Keep the right input's joins: a parenthesized join on
     the right side of a join, with its ON condition and USING comparisons,
     in SELECT and in UPDATE … FROM and DELETE … USING items. Every walk
     that reads a level's or a DML item's joins must see them:
     `push_set_roots`, `for_each_expr`, `compared_columns`,
     `for_each_query`, `level_inputs`.
  2. **`quantified`.** Coerce the array to the array type of the operator's
     right input, as PG17's `make_scalar_array_op` does. Record the element
     cast's function (§5.1: "a cast's function included").
  3. Add the gate's observed pairs to `t_priv_check`, with their records in
     `t_priv_record`: N1–N4, N7–N9 (as `g1n`, i.e. `r1` with five GRANTs,
     and as `r3`), and `n = ANY (ARRAY[i])` and `n = ANY (ARRAY[1, 2])` (as
     `r2` with `numeric(int4)` revoked).
  4. Add mutants NESTED-JOIN-RIGHT-DROPPED and ARRAY-COERCION-DROPPED, each
     killed by its pair.
- **C-2c-F2 (binder, small).** A quoted `"interval"`'s modifiers follow
  PG17's `intervaltypmodin`. The first modifier is the range bitmask (one
  of PG17's valid masks, 32767 the full range) and the optional second is
  the precision; any other first value, or more than two modifiers, is
  22023 `invalid INTERVAL type modifier`.
  - `"interval"(32767, p)` binds as `interval(p)`, with the WARNING past 6.
  - `"interval"(p)` with one modifier is a range, not a precision.
  - Pairs: the gate's table above, from 17.11.
  - It replaces Work 1 (iii)'s interval arm, and card C-2a's `(INTERVAL,
    [p])` arm, whose single modifier is not the precision.
- **C-2c-F3 (binder, small).** A set operation's own locking clause is
  checked before any operand is bound, as PG17's
  `transformSetOperationStmt` does. In `bind_query_inner`, a body that is a
  set operation, through parentheses, refuses the top query's first clause
  before `bind_set_expr`. Pairs from 17.11:
  - `(SELECT a FROM t FOR SHARE) UNION SELECT a FROM u FOR UPDATE` → 0A000
    `FOR UPDATE is not allowed with UNION/INTERSECT/EXCEPT`;
  - `(SELECT zz FROM t) UNION SELECT a FROM u FOR UPDATE` → the same 0A000.
- **C-2c-F4 (binder, small; card C-2a's code).**
  1. `bind_array` binds its elements in the clause it was given, not in
     `Clause::SelectList`. Pairs: `SELECT 1 FROM t WHERE 1 = ANY
     (ARRAY[count(*)])` → 42803 `aggregate functions are not allowed in
     WHERE`; `SELECT 1 FROM t JOIN u ON 1 = ANY (ARRAY[count(*)])` → 42803
     `aggregate functions are not allowed in JOIN conditions` (17.11).
  2. `ROW(a, b)` fails with §4's 0A000 `not supported yet: row
     constructors`. Here it gives 42883 `function row(integer, integer)
     does not exist`, because the surface pass refuses only the
     parenthesized form.
- **C-2c-F5 (tests; may ride with C-2c-F1).** Rows that kill the gate's
  surviving mutants, each observed on 17.11:
  - Y3: `SELECT 'x'::"varchar"(2147483648)` → 22003 `value "2147483648" is
    out of range for type integer`.
  - Y6: `SELECT 'x'::"varchar"(1, 2147483648)` and `SELECT
    1::pg_catalog.numeric(2147483648, 2, 3)` → the same 22003, with its
    number.
  - Y4: as `g1`, `DELETE FROM t USING u JOIN pt ON u.a = (SELECT a FROM pt
    LIMIT 1 FOR UPDATE) WHERE t.a = u.a` → `permission denied for table
    pt`.
  - Y1: `(SELECT a FROM t FOR UPDATE)`, `SELECT * FROM ((SELECT a FROM t
    FOR UPDATE)) s` and `(SELECT * FROM (SELECT a FROM t FOR UPDATE) x)
    UNION SELECT a FROM u` bind.
  - The arm's own word: `(SELECT a FROM t) UNION (SELECT a FROM u FOR
    SHARE)` → `FOR SHARE is not allowed with UNION/INTERSECT/EXCEPT`.
- **C-2-SPEC-3-F2 (existing; add).** These are doc-silent outcomes, all
  observed on 17.11 (`pg/c2c.out`):
  - item 9 gains T-3 (a)–(d), the leading-zeros text, and a quoted
    interval's modifiers (C-2c-F2);
  - new item: the set operation's own clause first (C-2c-F3), with S2–S9
    and T-6, T-7 and T-9;
  - new item: T-5, the INSERT target by name in RETURNING (PG binds) and
    in VALUES (42P01 with the "invalid reference" text and its DETAIL).
- **C-2-SPEC-3-F3 (existing; add).**
  - §5.2 pairs for C-2c-F1's statements and for the lock under a DML
    join's ON.
  - Beside §8 O-8: with EXECUTE on `int4eq` revoked from PUBLIC, PG 17.11
    runs `SELECT 1 FROM t JOIN (u JOIN pt USING (a)) ON true` by a merge
    join, and §5.1 still records the equality.

## Delivery
- **C-2a-F4:** delivered, except a quoted interval's wrong count
  (C-2c-F2).
  - (a) No modifier past int4 binds: 22003, text as written.
  - (b) A wrong count on varchar, time, timestamp and timestamptz is 22023
    `invalid type modifier`.
  - The HAVING row is in, and X2 is now caught.
- **C-2a-F6:** delivered.
  - (a) T5 and T6 bind and are recorded and checked as §5.2 says (as
    `r7`: `permission denied for table t`, as on 17.11).
  - (b) An arm's clause is refused. S2–S9, T-6, T-7 and T-9 agree with
    17.11.
  - One message regression when the top query holds a clause too
    (C-2c-F3).
- **C-2b-F1:** delivered as specified, items 1–4. R-1 and R-2's
  statements are denied as on 17.11. It does not unblock C-5 and C-6:
  C-2c-F1 now holds that block.
- **C-2b-F2:** delivered. The ON, GROUP BY, HAVING and ORDER BY pairs and
  records are in and agree with 17.11, and G1 and G2 are caught.
