Card: C-2-SPEC-4
Class: spec
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: T3 review sub-agent (Claude session d3a1f9fb-6105-42a6-b6fe-4b392b2d1bb8) for thread 45584af2-e651-490e-862c-3402320cffa3, the independent confirming P gate (round 3) of spec card C-2-SPEC-4 rework 2 (this agent wrote neither the card, its applications 8dd9d120, cea160a4 or 9547c45d, nor any part of draft 4, and is not the orchestrator)
Date: 2026-11-30
Gate-exit: GATE EXIT=0
Commit: 9547c45d41c6fadade09d3345c9c1245b96d5fbb
Mutants: spec text, none in code; the 3 new mutants judged against their pairs as written (all killed: PRIV-SAOP-COLUMN-EXEMPT by `SELECT 1 FROM tv, (SELECT ARRAY[1, …, 9] AS arr) s WHERE i = ANY (s.arr)` denied hashint4; PRIV-JOIN-SIDE-EQ-UNRECORDED by `SELECT 1 FROM t JOIN u ON t.c = u.a` failing with int8eq revoked; PRIV-JOIN-SIDE-EQ-ONLY-EQUALITY by `SELECT 1 FROM t JOIN u ON t.a < u.a` failing with int4eq revoked), the 17.11 side of each pair re-observed by this gate (g12 C02, F60, F64). The card's 28 planted doc faults re-run (check4.sh, own copy): 28 of 28 caught in both locales, on the lines the card names
Followups: C-2-SPEC-4-F4, C-2-SPEC-4-F5

## Verdict in brief

**REWORK**, on `9547c45d41c6fadade09d3345c9c1245b96d5fbb`. The mechanics are exact, and the previous verdict's R1, R2 and two NITs are closed: this gate re-ran a sample of each on 17.11 and every outcome holds. One defect remains, in the new F3 text (B22's Memoize bullet and D-1c):

- **R1.** The rule covers only an AND-term "that calls an operator of two arguments, each referring to a column". D-1c claims this covers "the comparisons that can become a join clause, which are the comparisons a Memoize key can come from". That claim is false. PG17's expression preprocessing turns other written terms into a two-argument join clause: `(x = y) = true`, `CASE WHEN true THEN x = y END`, and an OR whose branches share `x = y`. 17.11 memoizes these **under default settings** and checks the outer key's equality. The record holds no such equality for them, so it is **weaker than 17.11** on slice statements.

Two gaps predate this draft and go to follow-ups: C-2-SPEC-4-F4 (a NOT over an operator runs its negator) and C-2-SPEC-4-F5 (an equivalence class's derived cross-type operator). Both are weaker than 17.11 on the fixture under default settings. This gate recommends folding F4 into this rework, since it touches the same text.

## Mechanics
- **Card.** `cards/C-2-SPEC-4.local.md`, sha256 `e69f213e72de3571beef5a4e319f108f404c3cb9db3873a1a443ff0fb5281f75`, 38 blocks. It is byte-identical to the author's `rw2/C-2-SPEC-4.local.md`. Its diff against the round-2 card (`C-2-SPEC-4.card.pre-rw2.md`) was read in full: R1, R2, F3, the NITs, the new mutants and pairs, the Acceptance phrases and the dry run, and nothing else.
- **Branch.**
  - 86bc4f18 reverts cea160a4. `git show 86bc4f18:nucleus/v3/docs/C-2-binder.md` is draft 3 byte for byte (sha256 `16dfcbc3…c96b`, the same as the scaffold's).
  - 9547c45d applies the card. Its doc has sha256 `a1d585e697536f26b6aa833e10c9c01e0dee5c0c05371b21bda800ae7cd1aede`, byte-identical to `rw2/draft4.expected.md`.
  - The doc's word diff against cea160a4 has exactly the rework-2 hunks: §1.2's negator sentence, B22's array exception and equality source, the new Memoize bullet, the §5.2 pairs, the three mutants, the O-8 items, the Status and Changelog text, and the mutant count 85 → 88.
- **Scaffold and trial merge.**
  - The scaffold is `17c8758cfdac2f1a09ddd67223b31af0ca370dec`. The merge base is f8ae9660. The scaffold's 13 commits since then touch only `nucleus-store` and two other cards' verdicts.
  - `git merge-tree --write-tree nucleus/v3-scaffold 9547c45d` exits 0 with no conflict (tree `c42b1c49…`).
- **Scope.** `git diff --stat nucleus/v3-scaffold...9547c45d` shows `nucleus/v3/docs/C-2-binder.md` (+73 −31) and this verdict file. Both are allowed, and no protected path is touched.
- **Acceptance lines 1–9.** This gate extracted them from the card with its own script (`acc_lines.txt`, sha256 `d5211bd9…beff5`, 10 lines). They ran on a fresh `--no-local` clone at 9547c45d, with `nucleus/v3-scaffold` at 17c8758c. All 9 pass both in the default locale (en_CA.UTF-8) and under `LC_ALL=C`, and the clone stays clean. Line 10 is the fresh-gate below.
- **Interim Acceptance rule (TOOL-LISTLINE-1-F2).** No line takes `cargo test`'s stdout, and line 10 runs `gate.sh` plainly, so no line is weak.
- **Dry run.** This gate re-ran `check4.sh` (sha256 `37b04435…83e53`) from a copy in its own scratch, with the copy's `runacc.py` (`fe43b993…`) and `apply_blocks.py` (`72b6a913…`); the author's `dry/` is untouched.
  - The revert gives draft 3. The applied blocks equal `draft4.expected.md`, and the clean pass is ok in both locales.
  - **28 of 28 planted faults are caught**, each on the lines the card names and in both locales. The script prints only the default locale for the stray file; its log shows `LC_ALL=C line 9: FAIL` too.
  - The reverse gives draft 3 byte for byte. The scaffold's doc with the blocks applied gives the same bytes, and the numstat is `73 31`.
  - Line 7 hashes the whole doc, so any further fault of this gate's own would be caught there; none was planted.
- **NITs (round 2).** Closed. D-2's code guidance has `TypeRow` gain `hash: Option<FuncRef>`. "For the orchestrator" item 2 lists D-1b and D-1c, and names T-7 and F3 among the rules that widen `check`'s denials. B22 says "the operator's two input types are the same type".

## Fresh-gate
- **Command.** The scaffold's `fresh-gate.sh` was extracted through a `--depth 1 --no-local` clone, with `GIT_NO_REPLACE_OBJECTS=1`, `GIT_GRAFT_FILE=/dev/null` and hooks off for the clone. There was no `EXTRACT FAILED`, and the clone printed scaffold id `17c8758cfdac2f1a09ddd67223b31af0ca370dec`.
  - `fresh-gate.sh` has sha256 `40a5b232a5ac2c0cd1629ab6f7aa24396e1a6379d36db536a96a84ba35404899`.
  - `git-env.sh` has sha256 `8a784782b42b094ff82e5ad1b497feadab49e2a2f05328d765ae5eca0b073977`.
- **The run.** It was prefixed `systemd-run --user --scope --quiet -p CPUWeight=10000 --`, with `CARGO_TARGET_DIR=$HOME/.cache/nv3-target/gate-C-2-SPEC-4`. It ran as a background task, which this gate waited for, with stdout and stderr going to files. Its lines, verbatim:
```
fresh-gate: commit 9547c45d41c6fadade09d3345c9c1245b96d5fbb
fresh-gate: base 17c8758cfdac2f1a09ddd67223b31af0ca370dec
fresh-gate: checks passed (5160 files hashed in 1.95 s)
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
- **Result.** stderr was empty, and the command exited 0. The literal last line is `GATE EXIT=0`.
  - None of FAST-TRACK §3's known load or zombie rows occurred, and there was no SIGTERM, so no re-run was needed. `$fg` was removed afterwards.
- **Host smoke.** The card has no `## Host smoke` section. It adds no code, so nothing in it calls `systemd-run` or a bus. This gate's PG runs went through nbench's `nb-podman` alone, with no relay.

## PG 17.11 (the gate's own runs)
- **How they ran.** Each file ran through `nucleus/v3/bench/nbench/bin/nb-podman run --rm --network=none --user postgres -v <dir>:/work:ro,Z`, on image `docker.io/library/postgres@sha256:2d2b8998d31037bf721cfdf764d76ba74171b4fab3431b7f72c27c56ddbdf9e3`, whose `version()` is `PostgreSQL 17.11 (Debian 17.11-1.pgdg13+2)`.
  - One container at a time, each removed after its run (`podman ps -a` shows only an unrelated container, eight months old). `CARGO_BUILD_JOBS=2` was set.
  - The runner is C-2f's `run.sh` (`13d6d0a9…efe3b`). Statements run as `r2`, after a revoke from PUBLIC.
- **Files,** in `~/.cache/nv3-review/gate-C-2-SPEC-4-c3/pg/`:

  | Probe | .sql | .out | .err |
  |---|---|---|---|
  | g12 | `b0a0c45e…48198` | `2eb9d1d1…fab6b` | empty |
  | g13 | `9dbd146d…d9967` | `d955641a…bcc99` | empty |

  One `\echo` heading in g12 (line 52) holds an apostrophe and is cut. Its statements ran, and no outcome is affected.

**R1 of round 2 (the array exception): closed.**
- **Folded forms, `hashint4` revoked, each denied `permission denied for function hashint4`:**
  - E01, the typed literal in a FROM subquery (C01);
  - E02, `ARRAY[1, …, 9]` in a FROM subquery (C02);
  - E06, a one-row VALUES (C03);
  - E09, a USING merged column of two such subqueries (C04);
  - E10, a subquery `FROM u` with a constant output (C05);
  - E05, an outer reference in a scalar subquery (C06);
  - this gate's own `= SOME` over a FROM-subquery column (C07).

  B22 now records `hashint4` for each.
- **The negator.** N04, `<> ALL` over a FROM-subquery column, is denied `int4eq` with `int4eq` revoked (C40). With a table's column it runs (C41).
- **O-8's new forms, each run with `hashint4` revoked, and so truly stricter:**
  - OFFSET 0, LIMIT 1, DISTINCT and UNION ALL (C10–C13);
  - a two-row VALUES (C14);
  - the nullable side of a LEFT JOIN, and a FULL JOIN (C15, C16);
  - WHERE false (C17);
  - a scalar subquery cast to `int4[]` (C18);
  - a typed NULL array (C19);
  - an expression over a table's column (C20).
- **The exempt shapes run:**
  - a table's column (C30);
  - a FROM-subquery output that is that column, through one or two levels (C31, and this gate's C33);
  - a merged column of two table columns (C32);
  - this gate's outer reference, through a subquery, to a table's column (C34).
- **This gate's C35**, a FULL JOIN merged column of two table columns, is a COALESCE. It runs, and B22 records it, since it is not "that column". O-8's "an expression over a table's column" covers it.

**R2 of round 2 (the NOT IN / `<> ALL` equality): closed.**
- **This gate's own catalog query** (g12 R2) joins each §3.1 type's `<>`(T, T) to its `oprnegate` and compares that operator's `oprcode` with §1.2's equality name. Varchar goes through text.
  - It gives 0 mismatches over the 17 types, and `array_eq` for `int4[]` and `text[]`.
  - So "the function of the negator `=` of its `<>`" is §1.2's equality for every type, and the rule needs no trait change.
- **A sample.** `<> ALL` over a date array of 9 is denied `date_eq` (R2b). The author's Q01–Q17 cover the rest of the types.

**F3 (D-1c), what the rule covers. All of these hold:**
- With hash and merge joins off, `mx (int8) JOIN my (int4) ON mx.c = my.a` is denied `int8eq` (F11, M11). With `int4eq` revoked it runs: the key is the outer side's (F21, M21).
- `mz JOIN my ON my.a < mz.c` is denied `int4eq` (F23, M23), and runs with `enable_memoize` off (F41, M41). So the rule rightly covers any operator, `<` included, and the author's M50/M51 show the same under default settings.
- **The fixture, default settings, all run** (F60–F64):
  - with `int8eq` revoked: `t JOIN u ON t.c = u.a`, the EXISTS and `c IN (SELECT a FROM u)`;
  - with `int4eq` revoked: `t JOIN u ON t.c = u.a` and `t JOIN u ON t.a < u.a`.

  So O-8's M60–M63 entries are truly stricter.
- **The two moved controls** are `t JOIN u ON t.c = u.a` with `int4eq` revoked (F63) and `c IN (SELECT a FROM u)` with `int8eq` revoked (F62). Each runs on 17.11, and the new rule records the function revoked in each. Kept as "runs" controls they would contradict the record, so moving them into the stricter list is right.
- **The hunt** (g12 H, g13; hash and merge joins off unless named):
  - **A correlated scalar subquery** (H06) is a SubPlan, not memoized, and runs. The rule records `int8eq`, which is stricter (O-8's "where PG17 does not memoize").
  - **A key derived through an equivalence class** (H07: `mx JOIN ms (int2) ON mx.c = ms.s JOIN my ON ms.s = my.a`) is memoized on `mx.c` and denied `int8eq`. The rule holds `int8eq` from `mx.c = ms.s`, as D-1c says.
  - **IS NOT DISTINCT FROM** (H09) is not memoized, and runs.
  - **Operators of three or more arguments** do not exist in PG17. `paraminfo_get_equal_hashops` refuses Memoize for any parameterized clause that is not a two-argument `OpExpr`. BETWEEN is two comparisons (see R1).
  - **LATERAL** is outside §4, so this is not a defect. For whoever admits it: H08, `mx, LATERAL (SELECT count(*) FROM my WHERE my.a = mx.c::int4) s`, is memoized on the lateral Var `mx.c` and denied `int8eq`. A lateral reference keys Memoize by the Var's own type, wherever it stands, and not by the comparison argument's coerced type (here `int4`).
  - **The misses** are R1 below.

## Findings

**R1 (REWORK): B22's Memoize bullet misses terms that PG17's preprocessing turns into join clauses, so the record is weaker than 17.11.**
- **What draft 4 says.** In B22 the record covers "each AND-term of a WHERE or an ON that calls an operator of two arguments, each referring to a column and no FROM item's column referred to by both", and the subquery's correlated AND-terms likewise. D-1c says this covers "the comparisons that can become a join clause, which are the comparisons a Memoize key can come from".
- **What 17.11 does.** Before planning, `eval_const_expressions` and `canonicalize_qual` rewrite these terms:
  - `simplify_boolean_equality` makes `x = true` into `x`;
  - a CASE with a constant-true WHEN folds to its result;
  - `find_duplicate_ors` pulls an AND-term common to every branch of an OR out of the OR;
  - `negate_clause` makes `NOT (x <> y)` into `x = y`.

  The result is a two-argument join `OpExpr`, which a parameterized nested loop may memoize.
- **Observed, default settings** (g13; `mo (c int8)` of 2,000 rows over 3 keys and `mi (a int4)` of 1,000,000 rows, indexed, analyzed; as `r2`). Each plan is Nested Loop → Memoize, `Cache Key: mo.c`, `Index Cond: (a = mo.c)`. With `int8eq` revoked, each is denied `permission denied for function int8eq`:
  - `SELECT count(*) FROM mo JOIN mi ON (mo.c = mi.a) = true` (D02);
  - `… ON (mo.c = mi.a AND mi.a > 5) OR (mo.c = mi.a AND mi.a < 2)` (D03);
  - `… ON CASE WHEN true THEN mo.c = mi.a END` (D04);
  - `… ON NOT (mo.c <> mi.a)` (D01) and `FROM mo, mi WHERE NOT (mo.c <> mi.a)` (D05).

  With hash and merge joins off, the same shapes over `mx`/`my` are memoized and denied, and so are two more (H01–H05):
  - `ON my.a BETWEEN mx.c AND mx.c`, with `Cache Key: mx.c` and `Index Cond: ((my.a >= mx.c) AND (my.a <= mx.c))`;
  - `ON my.a IN (mx.c)`.

  The correlated `EXISTS (SELECT 1 FROM mu WHERE NOT (mu.a <> mx.c))`, over a primary-keyed inner, is memoized and denied too (E01).

  With `enable_memoize` off, D01–D03's shapes run (B01–B03). An OR with no common term (`ON mx.c = my.a OR my.a = 1`) is not memoized (a BitmapOr) and runs (C01).
- **The record.**
  - D02's only AND-term is a `=`(bool, bool) with a constant side, D03's is an OR, and D04's is a CASE. None calls "an operator of two arguments, each referring to a column", so the record holds `int84eq` and no `int8eq`. That is weaker than 17.11, for slice statements, under default settings.
  - D01 and D05 (an AND-term that is a NOT), BETWEEN (bound "as two comparisons", §4) and a one-element IN list depend on how one reads "AND-term that calls"; the text does not settle them. E01 is the subquery clause's form of D01.
  - D-1c's claim quoted above is therefore false.
- **The fix,** a text change with pairs:
  - **Widen the bullet** to every call of an operator of two arguments, wherever it stands in a WHERE, an ON or a subquery's WHERE, whose arguments meet the side condition (under AND, OR, NOT and CASE, as an argument of a boolean comparison, BETWEEN's two comparisons, and an IN list's comparisons of elements that refer to a column), and say so by name.
  - **Put the nested calls PG17 does not memoize into O-8.** C01's OR runs on 17.11 and would be recorded.
  - **Correct D-1c's claim.**
  - **Add one Acceptance phrase**, plus D02 or D03 as card evidence, like M50/M51. They need large tables.
  - A simpler and stricter alternative: every call of a two-argument operator anywhere in the statement whose arguments refer to columns of different FROM items or query levels, with O-8 for the rest.

**Checked and sound:**
- **R1, R2 and both NITs** of the round-2 verdict are closed, as above.
- **F3's rule** covers every observed top-level shape: M01–M23, M41, M50/M51, any operator (`<` included), either side as outer, an expression key, a LEFT JOIN, a WHERE join, and a derived key (H07).
- **F3's O-8 entries** M60–M63, and the inner-side, semi-join and Memoize-off entries, each run on 17.11 (F60–F64, M16, M17, M19, M21, M41), so the rule is stricter there.
- **The three new mutants** are each killed by their pair as written.

## Implementation consequences
The round-2 verdict's (A) and (B) stand, as amended there.
- **(A)** also takes D-1c's rule, as this rework fixes it. It needs no catalog field beyond §1.2's equality. If F4 is folded, the operator row must give the negator, or the rule must state the negator's function some other way, since `negate_clause` uses `get_negator` on any operator.
- **C-2g's corpus (iii)** gains joins and correlated subqueries over cross-type and `<` comparisons, top-level and in the rewritten forms of R1, with large analyzed tables for the memoized plans. Its `known.tsv` gains `O8` kinds for a side's equality where 17.11 does not memoize.
- **The block on `privileges::check` (C-5, C-6)** should wait for this rework and for F4's and F5's rulings, since both are weaker than 17.11 on the fixture under default settings.

## Follow-ups
- **C-2-SPEC-4-F4: a NOT over an operator runs the operator's negator (spec, security; pre-existing since draft 1).**
  - **The gap.** `eval_const_expressions` (`negate_clause`) replaces `NOT (x op y)` with `x negator(op) y` wherever the operator has a negator, and the executor checks EXECUTE on the negator's function. The record holds only the written operator's function.
  - **Observed** (default settings, the fixture's `tv`, as `r2`):
    - `SELECT 1 FROM tv WHERE NOT (i <> 1)` is denied `int4eq` with `int4eq` revoked (g12 X01), while `i <> 1` runs (X02);
    - `SELECT 1 FROM tv WHERE NOT (i < 1)` is denied `int4ge` with `int4ge` revoked (g13 X05), while `i < 1` runs (X06).
  - **The fix.** A spec card rules on it. For example: record, for a NOT over a call of an operator that has a negator, the negator's function after the operator's own, with `operators` giving the negator (§1.2). Or say the record follows PG17's negation, and put the operator's own function in O-8.
  - It touches the same text as this rework's R1, so this gate recommends folding it in.
- **C-2-SPEC-4-F5: an equivalence class's derived cross-type operator (spec, security; pre-existing since draft 1).**
  - **The gap.** From `a = b AND b = c`, PG17 derives `a = c` (`generate_base_implied_equalities_const`, `generate_join_implied_equalities`). It uses the opfamily's member for the two types, a function the statement never writes, and checks it.
  - **Observed** (default settings, the fixture, as `r2`): `SELECT 1 FROM t JOIN u ON t.c = u.a WHERE u.a = 1::int2` is denied `int82eq` with `int82eq` revoked (g12 X03). The record holds `int84eq` and `int42eq` (and, by D-1c, `int8eq`, `int4eq` and `int2eq`), but not `int82eq`.
  - D-1c's sentence on derived clauses is right only for the equalities, not for the derived operator's own function.
  - With the fixture's one-row tables, the join chain `t JOIN u ON t.c = u.a JOIN s2 ON u.a = s2.s` ran (X04); whether a derived join clause is used depends on the plan.
  - **The fix.** A spec card rules on it. For example: record, for each set of columns and constants that the statement's top-level `=` AND-terms make equal (an equivalence class, with PG17's rules for outer joins), the opfamily's `=` for each pair of the set's types. Or record nothing and declare a gap. Add pairs and a mutant.
