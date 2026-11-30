Card: C-2-SPEC-4
Class: spec
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-5 (high)
Gate-session: T3 review sub-agent (Claude session ec958a58-3a6a-447b-a5c4-0fd62d5a1606) for thread 45584af2-e651-490e-862c-3402320cffa3, the independent P gate of spec card C-2-SPEC-4 (this agent wrote neither the card, its application 8dd9d120, nor any part of draft 4, and is not the orchestrator)
Date: 2026-11-30
Gate-exit: GATE EXIT=0
Commit: 8dd9d120fa6812403339ccaf09915824ff8e69e5
Mutants: spec text, none in code; each of the 12 new mutants judged against its pair as written (all killed: PRIV-GROUP-EQ-UNRECORDED by `GROUP BY v` denied texteq; PRIV-UNION-ALL-EQ by UNION ALL running; PRIV-SETOP-EQ-OPERAND-TYPE by `i UNION n` denied numeric_eq; PRIV-IO-UNRECORDED by `1::text` denied int4out; PRIV-IO-OUTPUT-ONLY by `1::text` denied textin; PRIV-IO-CONST-ONLY by the stricter pair `i::text`; ARRAY-LENGTH-COERCION-DROPPED and TYPED-NULL-ARRAY-NO-NODE by their varchar pairs; the three COMMON-TYPMOD ones by their typmod pairs; MERGED-COPIED by the 5,000-join node count), each pair re-observed on PG 17.11 by this gate where it is a PG fact. The card's 12 planted doc faults re-run (check4.sh, own copy): 12 of 12 caught on the lines the card names. The gate's own 4 planted faults (varchar's equality renamed; I/O order swapped; the GROUP BY/DISTINCT order swapped; "and §3.6" dropped from the equality's type): 4 of 4 caught (lines 5 and 7, or 7)
Followups: C-2-SPEC-4-F1, C-2-SPEC-4-F2

## Verdict in brief

**REWORK**, on `8dd9d120fa6812403339ccaf09915824ff8e69e5`. The mechanics are exact, Q-2 is written soundly and is never weaker than 17.11, and every other outcome this gate re-ran holds. Two statements in the new text contradict PG 17.11, as this gate observed it:
- **R1.** §5.1 says the record does not hold "an aggregate's DISTINCT". 17.11 checks the equality of an aggregate's DISTINCT when the aggregate has two or more arguments, so draft 4 is **weaker than 17.11** there.
- **R2.** §2.6, as B10 words it, fails an ORDER BY item over a set operation or VALUES with 0A000 before the item's own faults. 17.11 gives the item's own 42703 or 42803 first, and so do merged card C-2e's rows W1–W3.

Both fixes are small text changes, with pairs. Two pre-existing spec gaps are follow-ups.

## Mechanics
- **Card:** `cards/C-2-SPEC-4.local.md`, sha256 `dedb36938b4fa046f0ae4a1b31f8c3578aa8fcbcc488983179fe42b888fcf4a1`, 38 blocks.
- **Base:** `git show nucleus/v3-scaffold:nucleus/v3/docs/C-2-binder.md` has sha256 `16dfcbc3…c96b`, the Base line's value. Scaffold `f8ae96608244f1147778f5edb6435e1d107247b5` is the merge base of the tip.
- **Own parser:** `myapply.py`, in `~/.cache/nv3-review/gate-C-2-SPEC-4/`, written fresh and independent of `apply_blocks.py`. It checks that each Old occurs once in the base and once at its turn, in file order, with no overlap. Result: `blocks 38`, 327 lines, sha256 `743dea3a…f18e` (date 2026-11-30), **byte-identical** to the tip's doc and to the author's `draft4.expected.md`.
- **Scope:** `git diff --stat nucleus/v3-scaffold...8dd9d120` shows only `nucleus/v3/docs/C-2-binder.md` (+60 −31), which is in Touch only. No protected path is touched, and the worktree is clean.
- **Acceptance lines 1–9:** extracted from the card by script and run on a fresh `--no-local` clone at 8dd9d120. They pass 9 of 9 in the default locale (en_CA.UTF-8) and 9 of 9 under `LC_ALL=C`. Line 10 is the fresh-gate below.
- **Interim Acceptance rule (TOOL-LISTLINE-1-F2):** no Acceptance line takes `cargo test`'s stdout, and line 10 runs `gate.sh` plainly. No line is weak.
- **Dry run:** `check4.sh`, re-run from a copy (sha256 `87a6a862…4edd`) so the author's `dry/` is untouched. The clean pass is ok. All 12 faults are caught by the lines the card names: q1-dropped 5 7; q2-output-only 5 7; typmod-gone 5 7 8; mutant-row 4 7; mutant-def 4 7 8; word-change 7; no-draft4 2 7 8; date-left 1 2; old-kept 6 7; o8-merge 5 7 8; locks-gone 5 7; stray 9. The reverse gives draft 3 byte for byte.
  - Note: the card's list calls `locks-gone` "the HAVING order's source dropped". It is the `CheckSelectLocking` order phrase.
- **Own faults:** each committed on the clone, run through the card's `runacc.py` in both locales, then reset. The clone is clean at 8dd9d120.

## Fresh-gate
- **Command.** Prefixed `systemd-run --user --scope --quiet -p CPUWeight=10000 --`. It ran from a `--depth 1 --no-local` scaffold extract, which printed scaffold id `f8ae96608244f1147778f5edb6435e1d107247b5` with no `EXTRACT FAILED`.
  - `fresh-gate.sh` sha256 `40a5b232a5ac2c0cd1629ab6f7aa24396e1a6379d36db536a96a84ba35404899`.
  - `git-env.sh` sha256 `8a784782b42b094ff82e5ad1b497feadab49e2a2f05328d765ae5eca0b073977`.

  It ran as a background task, which the gate waited for. stdout and stderr were captured to files. Its lines, verbatim:
```
fresh-gate: commit 8dd9d120fa6812403339ccaf09915824ff8e69e5
fresh-gate: base f8ae96608244f1147778f5edb6435e1d107247b5
fresh-gate: checks passed (5159 files hashed in 3.36 s)
fresh-gate: 2 file(s) matched through their eol conversion
STEP test EXIT=0
STEP clippy EXIT=0
STEP fmt EXIT=0
STEP deny EXIT=0
STEP wasm32 EXIT=0
STEP core-paths-selftest EXIT=0
STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)
STEP api-surface-selftest EXIT=0
STEP api-surface EXIT=0
GATE EXIT=0
```
- **Result.** stderr was empty and the command exited 0. None of FAST-TRACK §3's known load or zombie rows occurred, and there was no SIGTERM, so no re-run was needed. `$fg` was removed afterwards.
- **Host smoke.** The card has no `## Host smoke` section. This gate's PG 17.11 runs went through nbench's `nb-podman` alone, with no relay. The card adds no code.

## PG 17.11 (the gate's own runs)
- **How they ran:** through `nucleus/v3/bench/nbench/bin/nb-podman run --rm --network=none --user postgres`, image `docker.io/library/postgres@sha256:2d2b8998…f9e3`, with `version()` = `PostgreSQL 17.11 (Debian 17.11-1.pgdg13+2)`. One container at a time, each removed after (`--rm`), with `CARGO_BUILD_JOBS=2` set. The runner is card C-2f's `run.sh` (13d6d0a9…).
- **Files,** in `~/.cache/nv3-review/gate-C-2-SPEC-4/pg/`: `g4.sql`/`g4.out` (d18d9055…/30214f06…), `g5` (6725030c…/6db66d64…), `g6` (07288137…/235bf5ea…; the varchar revoke written `pg_catalog."varchar"(varchar, int4, bool)`) and `g7` (4d3866fd…/91e54a10…).
- **The fixture:** the card's `s4a` tables and roles (t, u, tv, pt; r2, r8). Revokes are from PUBLIC, and statements run as `r2` unless named.

**Re-observed as the card says:**
- **Q-1, with texteq revoked.** These are denied `texteq`:
  - `SELECT 1 WHERE EXISTS (SELECT v FROM tv UNION SELECT v FROM tv)`;
  - `SELECT (SELECT max(i) FROM tv GROUP BY tx LIMIT 1)`;
  - `SELECT DISTINCT i, tx FROM tv`, `GROUP BY v || 'x'` and `SELECT 'a'::text UNION SELECT 'b'::text`;
  - GROUP BY v and `v UNION v` under a forced HashAggregate (`enable_sort = off`, plan shown) and a forced sort.

  These run: `count(DISTINCT v)`, `SELECT DISTINCT 'x'::text FROM tv` and `GROUP BY i, 'x'::text` (the O-8 constants).
- **Q-1, other functions.**
  - With numeric_eq revoked, `i UNION n` and `i UNION (i UNION ALL n)` are denied.
  - With int4eq revoked, as r8, the ON CONFLICT arbiter runs.
- **Q-2, with int4out revoked.** `1::varchar` and `ARRAY[1]::text[]` are denied. `i::varchar`, `i::int8` and `ARRAY[1]::text` run.
- **Q-2, with int4in revoked.** `'5'::text::int4` is denied. `'5'::int4`, `tx::int4` and `'{1}'::text::int4[]` run.
- **§5.2's stricter list, with `varchar(varchar, int4, bool)` revoked.**
  - S01–S08 run on 17.11, each a stricter pair of B25: `v::varchar(5)`, `ARRAY[v]::varchar(5)[]`, the unread subquery, the EXISTS select list, `ARRAY[NULL]::varchar(2)[]`, `ARRAY[v, NULL::varchar]::varchar(3)[]`, `COALESCE(v, NULL)::varchar(3)` and `ARRAY[v, NULL]::varchar(3)[]`.
  - These are denied: `NULL::varchar[]::varchar(2)[]`, `CAST(NULL AS varchar(3)[])` and `GREATEST(v, NULL)::varchar(3)`.
  - These run: `GREATEST(v, v)::varchar(3)` and `NULL::varchar(2)`.
- **Merge join.** With int4eq revoked, `SELECT 1 FROM t JOIN (u JOIN pt USING (a)) ON true` plans a Merge Join and runs (T-5).
- **§3.6's typmods, as view columns.** `v UNION NULL` and the VALUES/NULL form give `character varying`; `ARRAY[v, v]` gives `character varying(3)[]`; the timestamp(3)/timestamptz(3) CASE gives `timestamp with time zone`.
- **Names and clauses:**
  - `USING (a, zz, a)` → 42703 `… does not exist in left table`;
  - the NATURAL repeat gives columns `a|b|b|d`;
  - the right-side repeat → 42702 `… in right table`;
  - the set operation's `ORDER BY -1` → 42P10;
  - `(… OFFSET 1) OFFSET 1` → 42601;
  - `SELECT varchar(1)` → 42601;
  - `"varchar"('x')` gives column `varchar`;
  - `'1 year 2 days'::"interval"(6)` gives `1 year`;
  - `HAVING true FOR UPDATE` → the HAVING 0A000;
  - `FOR UPDATE OF v` on VALUES runs;
  - `1::integer[]` and `1::varchar(2)[]` → 42846, named as B13 names them.
- **The card's own record.** The `s4a.out` EQT block (18 types, each function named by the catalog query and denied for all three statement forms), H01–H11, I01–I20 and IOFN are as the card quotes them.

## Findings

**R1 (REWORK): an aggregate's DISTINCT is checked by 17.11 when the aggregate has two or more arguments.**
- **What draft 4 says.** B22, in §5.1: "It does not hold what PG17 never checks (observed, §5.2): an aggregate's DISTINCT, …". The card's D-1 says the same ("Not recorded … an aggregate's DISTINCT (`count(DISTINCT v)`)").
- **What 17.11 does,** with texteq revoked, as r2 (`g4.out` G1i, G1j; `g5.out` Z1, Z2, Z5):
  - `SELECT string_agg(DISTINCT v, ',') FROM tv`, `SELECT string_agg(DISTINCT tx, tx) FROM tv`, `SELECT string_agg(DISTINCT v, v) FROM tv` and `SELECT string_agg(DISTINCT i::text, ',') FROM tv` → 42501 `permission denied for function texteq`.
  - The same holds over no rows (`… WHERE false`, Z5). With `float8eq(float8, float8)` revoked, `SELECT corr(DISTINCT x, y) FROM f` → `permission denied for function float8eq`, while `corr(x, y)` and `sum(DISTINCT x)` run (`g8.out`; `g8.sql`/`g8.out` 579b9372…/d17ea5ff…).
  - The single-argument forms run: `count(DISTINCT v)` (G1e), `array_agg(DISTINCT v)` (Z3) and `i, count(DISTINCT v) … GROUP BY i` (G1k).
- **Why.** The rule is PG17's `ExecInitAgg`/`build_pertrans_for_aggref`, read from the sources and matching every row above. One DISTINCT column takes `fmgr_info` of the equality, with no ACL check. Two or more take `execTuplesMatchPrepare` → `ExecBuildGroupingEqual`, the same checked path §5.1 cites for GROUP BY.
- **Why it matters.** §4 admits "DISTINCT inside an aggregate", and `string_agg(text, text)`, `string_agg(bytea, bytea)`, `corr`, `covar_pop` and `regr_slope` (float8, float8) are PG17 catalog aggregates (`g8.out`). So draft 4's record is weaker than 17.11 for a slice statement, and the exclusion is written as if observed. That contradicts §5.1's premise and the orchestrator's "never weaker". Acceptance line 5 pins the wrong phrase.
- **The fix,** for the rework and the orchestrator to pick:
  - (a) Record, for an aggregate call with DISTINCT and two or more arguments, the equality function (§1.2) of each argument's type after its coercion to the aggregate's input type, in argument order, once by id, as 17.11 does. Keep "an aggregate's DISTINCT of one argument" in the not-held list. This gate recommends (a), as Q-1 is written "as 17.11 checks them".
  - (b) Record it for every DISTINCT aggregate, as an O-8 kind.

  Either way: add a §5.2 pair (the four statements above, denied; `count(DISTINCT v)` and `array_agg(DISTINCT v)` running), a mutant (for example PRIV-AGG-DISTINCT-EQ-UNRECORDED: the equality of a multi-argument DISTINCT aggregate is left out; with (a), also one that records a single-argument one), a place in D-1's order, and Acceptance lines 4 and 5 updated.

**R2 (REWORK; card T-3 ruled): §2.6 must say an ORDER BY item's own faults come first, over a set operation, VALUES and parentheses.**
- **What B10 says.** "An item that is not an output column's name or position fails, an aggregate included: … → 0A000 `invalid UNION/INTERSECT/EXCEPT ORDER BY clause` …", and for VALUES "an aggregate in it fails with 0A000 `not supported yet: aggregates in the ORDER BY of VALUES`".
- **What 17.11 does** (`g7.out`; verdict C-2e's `g2e.out` W1–W4):
  - `SELECT 1 UNION SELECT 2 ORDER BY count(*) + zz`, `VALUES (1) ORDER BY count(*) + zz`, `(SELECT 1) ORDER BY count(*) + zz`, `VALUES (1) ORDER BY zz + count(*)` and `SELECT a FROM t UNION SELECT a FROM u ORDER BY zz + 1` → 42703 `column "zz" does not exist`.
  - `SELECT 1 UNION SELECT 2 ORDER BY count(count(*))` and `VALUES (1) ORDER BY count(count(*))` → 42803 `aggregate function calls cannot be nested`.
- **Why it is a contradiction.** Read as written, B10 gives these 0A000. The merged crate already gives 42703 for W1–W3: verdict C-2e upheld the deferred refusal, and its rows are in `t_bind_surface`. Card C-2f is bringing G1–G3 to 42803. So draft 4 contradicts 17.11 and merged tests.
- **The fix.** One sentence in B10: the item is bound first, and its own faults are raised as PG17 raises them (an unknown column 42703, a nested aggregate 42803). Only then is it checked to be an output column, or refused as an aggregate in VALUES's ORDER BY. Add W1–W5 and the two nested forms as pairs. The rest of T-3, the rows g8 … P9 of C-2e-F3, agrees with B9–B11 as written, and stays in C-2f's tests.

**Checked and sound:**
- **Q-1's clauses** are right. Its function resolution (`lookup_type_cache`/`GetDefaultOpClass`; varchar → `texteq`; arrays → `array_eq`) matches EQT for all 18 types. The set operation's column type after §3.6 matches E31 and G6a/G6b.
- **D-1's order** is stated and total.
- **Q-2 as written is sound and never weaker than 17.11.** It records the source output function, then the target input function, for every conversion by I/O, constant or not, and the element types' functions for array-to-array. 17.11 checks a subset (constants it folds, never `array_out`/`array_in`), and never the excluded unknown-constant input (I17, P02) or a `pg_cast` function's (I20). Every O-8 entry of B37 is a superset of a 17.11 check, observed to run there.
- **The catalog trait change is sound and minimal.** The type row gives input, output and equality by id and name, the equality optional. It is what Q-1 and Q-2 need and no more, and B-4a's reads (`pg_type`, `pg_opclass`, `pg_amop`) are the right sources.
- **D-3 matches `buildMergedJoinVar`.** PG17's `l_colvar`/`r_colvar` come from `buildVarFromNSColumn`, so an input join's merged column is a Var of that join's RTE. The §1.3 pair kills MERGED-COPIED.
- **§4's locking text** matches `CheckSelectLocking`'s order and `transformSetOperationStmt` (G7i re-observed).
- **The folded follow-ups are written faithfully to their sources,** and none of the QUEUE items is dropped:
  - C-2-SPEC-3-F1;
  - F2 items 1–9 with C-2c's, C-2d's and C-2e's additions;
  - F3 with C-2b's R-1/R-2/F2, C-2c-F1's pairs, C-2d-F1, C-2e's S52/H26/A4/e8/A13e/f8, and T-9 (c)/(d).

  Item 7 is closed with a sound reason. T-1, T-2 and W1–W4 are open; W1–W4 is R2.

**NITs:**
- **NIT-1 (D-1, and B37's last paragraph).** H06's `texteq` is HAVING's own `=`, checked before its argument `textcat`, not the grouping equality. With HAVING's `=` removed, 17.11 names `textcat` first (`g4.out` G2a: `HAVING (max(v) || 'x') IS NOT NULL`). G2c–G2e also name `textcat` first. So H03–H06 do not show that "17.11 has no single order" or that the name "depends on its plan". The outcomes quoted are right and "the record's order decides" stands. Reword, or cite H06 as the outer function named first.
- **NIT-2 (B22).** "Element types' for an array's elements" means array-to-array only, as B15 says. An array to or from a string records `array_out`/`array_in`, not the element's functions (I13–I16). One clause would say so.
- **NIT-3 (`pg/s4a.sql`).** Two `\echo` headings hold an apostrophe, and psql reports `unterminated quoted string` (`s4a.out` lines 21, 413). Only the headings are cut; no outcome is affected.

**Rulings on T-1 to T-6:**
- **T-1:** as recommended; the card that admits aliased joins adds L07's pair.
- **T-2:** a spec gap, not a correctness fault; C-2-SPEC-4-F2.
- **T-3:** R2 above.
- **T-4:** as written. The quoted rows hold under §3.4 and §5.1, and the remaining ones stay in C-2d's and C-2e's tests.
- **T-5:** as written; re-observed here (M01).
- **T-6:** not this card's.

## Implementation consequences
These hold once the rework lands; R1 adds one rule and one mutant to the implementing card.

- **Merged code and tests that draft 4 invalidates:**
  - **The catalog trait (C-2a).**
    - `src/catalog.rs` `TypeRow` gains `input`, `output` and `equality: Option<…>`.
    - `src/types.rs` `type_row` builds `TypeRow` in three fallback arms, which need the three fields from the doc's constants.
    - `tests/support/mod.rs` (the double, `TypeRow` at :177 and :191, `impl Catalog for MemCatalog` at :849) needs §6's new fixture rows.
    - The change breaks compilation of every caller until all three are done.
  - **The merged column (C-2a, D-3).** `src/bind/query.rs` `column_expr` expands an input join's merged column into a new subtree at every read. Draft 4 needs a reference to it: a new `Head` (or equivalent) in `src/statement.rs`, an api-surface change. Every walk that reads it must follow it, `src/priv.rs` included, so the conversion is still recorded where the chained merged column is read. The existing pair `SELECT 1 FROM u LEFT JOIN (SELECT c AS a FROM t) v USING (a) JOIN t w USING (a)`, denied `int8` (`priv_check.rs:668`, `priv_record.rs:445`), guards that. `tests/bind_limits.rs:226-231` describes the draft-3 nested COALESCE; its row still binds, but the comment becomes wrong.
  - **`ARRAY(subquery)` (C-2a, D-5).** `src/bind/expr.rs:993` `not_supported("subquery arguments")` must say `ARRAY subqueries` for `ARRAY(…)`. No test row asserts the old name.
  - **Type keywords in function position (C-2a, D-4).** `SELECT varchar('x')` and the rest bind as casts today and must give 42601. No existing row asserts the cast.
  - **`t_priv_record` rows (C-2b to C-2e)** that compare exact records and change under Q-1 and Q-2:
    - `priv_record.rs:316`, `… SET b = excluded.c::text` (int8 to text by I/O), gains `int8out` and `textin`;
    - :646, `SELECT count(*) FROM u GROUP BY a`, gains `int4eq` after `count`;
    - :662, `SELECT d FROM u GROUP BY d ORDER BY d`, gains `texteq`;
    - :860, `(SELECT * FROM (SELECT a FROM t FOR UPDATE) x) UNION SELECT a FROM u`, gains `int4eq`;
    - :1154, `SELECT v FROM tv UNION SELECT 'q'::varchar`, gains `texteq`;
    - :1159, `SELECT ARRAY[v] FROM tv UNION SELECT ARRAY['x'::varchar]`, gains `array_eq`.

    No `t_priv_check` row revokes an equality or I/O function, so no existing pair flips.
- **Card C-2f (running against draft 3)** does not conflict in rules. Draft 4's §3.6, §3.4 (array length per element, strings to arrays by I/O), §2.6 and §3.8 are what C-2f implements. Two things carry over:
  - Its `t_priv_record` rows over UNION or INTERSECT will lack the equality that draft 4 adds, and the implementing card adds it. These are Table 2a's H03, H12, H21 and HI1 (`varchar`-only records), and N3 (`numeric`).
  - Its `t_bind_types` row R1 says the I/O cast carries "no function". If the implementing card puts the I/O functions on the cast node, that row changes too. R2's sentence is what C-2f's G1–G3 and the existing W1–W3 rows already do.
- **Card C-2g (held)** must change:
  - **(i) D-7 and Work 3.** Take the equality from the type row of §1.2, not from `operators(pg_catalog, "=")`. Order it as D-1 says: after every expression function of the statement, query by query, not after each query's own functions. Apply R1's rule for DISTINCT aggregates in place of "an aggregate's DISTINCT is not recorded".
  - **(ii) `known.tsv`.** Drop the `pending Q-2` class. Add `O8` lines for the over-fn kinds draft 4 makes stricter: the I/O functions of a column, a typed NULL or an unread or array conversion; a constant GROUP BY or DISTINCT item.
  - **(iii) The corpus.** Add cross-type IN, ANY and EXISTS subqueries (C-2-SPEC-4-F1) and two-argument DISTINCT aggregates (R1), so the sweep can see both classes.
  - **(iv)** If Q-1 moves to the implementing card below, Work 3 shrinks to its rows.
- **The implementing card plan.** No merged C-2 card implements draft 4's new rules.
  - **(A) The privilege part, a new C-2 card, tier R.** Base it on C-2f's merge: it edits the same `statement.rs`, `bind/query.rs`, `priv_record.rs` and `priv_check.rs`. It does D-1 with R1, D-2, the `TypeRow` fields and the double's rows, §5.2's new pairs, and the 6+1 I-PRIV-RECORD mutants, and updates the six rows above and C-2f's five.
  - **(B) The rest, a C-2 card, tier F**, which may ride with (A): D-3 (MERGED-COPIED, with PRIV-MERGED-CAST-UNRECORDED's chained pair as its privilege guard), D-4, D-5, R2's rows, and the §2.4/§2.6/§3.1/§3.8/§4 pairs not yet rows.
  - **Then C-2g**, rebased on (A).
  - The block on `privileges::check` (C-5, C-6) waits on (A), C-2f, C-2g, and C-2-SPEC-4-F1's ruling.

## Follow-ups
- **C-2-SPEC-4-F1: a hashed subquery's equality (spec, security; pre-existing since draft 1; needs an orchestrator ruling like Q-1).**
  - **The gap.** 17.11 builds the hash table of an IN, `= ANY` or NOT IN subquery with the equality of the subquery output's own type. It finds it through `get_compatible_hash_operators`, and `ExecInitSubPlan` checks EXECUTE on it through `ExecBuildGroupingEqual`. That is a different function from the operator's when the operator is cross-type. A correlated EXISTS that the planner turns into a hashed ANY, and a semi-join whose inner side it makes unique, do the same.
  - **Observed,** with int4eq revoked, as r2, with `t.c` int8, `u.a` int4 and the operator `int84eq` (`g4.out` G3a–G3d, `g5.out` X3–X5, X8):
    - `SELECT c IN (SELECT a FROM u) FROM t`, `… IN (SELECT a FROM u WHERE false)`, `SELECT c = ANY (SELECT a FROM u) FROM t`, `SELECT c IN (SELECT 1) FROM t`, `SELECT 1 FROM t WHERE c IN (SELECT a FROM u)`, `… OR b = 'q'`, `… WHERE c NOT IN (SELECT a FROM u)` and `SELECT EXISTS (SELECT 1 FROM u WHERE u.a = t.c) FROM t` → 42501 `permission denied for function int4eq`.
    - Controls: `c = 1`, `t JOIN u ON t.c = u.a`, `c > ANY (SELECT a FROM u)` and `n IN (SELECT i FROM tv)` (no cross-type operator) run, and so does the IN form when the outer scan is never started.
  - **The record holds only `int84eq`,** so drafts 1–4 are weaker than 17.11 here. Draft 4 did not introduce this.
  - **The fix.** A spec card rules it: record the right-hand type's equality for a hashable cross-type IN, ANY or NOT IN subquery operator, and for an equality in a correlated EXISTS, either as 17.11 does where its plan is fixed or always, as O-8. It adds pairs, a mutant and C-2g corpus rows. The block on `privileges::check` should wait for the ruling.
- **C-2-SPEC-4-F2: T-8's reach in §4 (spec, small).** The keyword interval with fields (`INTERVAL YEAR TO MONTH` and the like) is refused by the crate with 0A000, but §4's "Outside, by name" list does not name it. The next binder spec card names it as the crate words it, after observing that message, or the implementing card makes the crate use a listed name.
