Card: C-2-SPEC-3
Class: spec
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-5 (high)
Gate-session: T3 review sub-agent, delegated task 91caf410-fd4d-495d-ba06-1bb31d0e7739 (Claude session 233d58dc-28b1-4ef0-9b6a-df4b8cc25d8a) for thread 45584af2-e651-490e-862c-3402320cffa3, the independent P gate of card C-2-SPEC-3 rework 1 (this agent wrote neither the card nor its application a1e2134d, and is not the orchestrator)
Date: 2026-11-29
Gate-exit: GATE EXIT=0
Commit: a1e2134d2582aec2a0f6b93eec2f5b31541466ac
Mutants: spec text, none in code; the 13 new mutants were judged against their pairs as written, each pair observed on PG 17.11 by the gate where it is a PG fact. NAME-WEAK-CAST-KEPT caught ('1'::text::int4 is int4, observed), NAME-CASE-FIXED caught (CASE … ELSE a is a), NAME-SUBQUERY-NONE caught ((SELECT 1 AS z) is z), SAME-NAME-RELATIONS-CONFLICT caught (x, a FROM s2.t, t binds), TABLE-REF-FIRST-WINS caught (42P09), SCHEMA-QUALIFIER-IGNORED caught (42P01 + DETAIL), MERGED-LEFT-ALWAYS caught (RIGHT reads u.a), MERGED-INNER-CONVERTED caught (INNER int4/int8 reads the int8 copy), MERGED-UNCONVERTED caught (LEFT gives bigint), MERGED-NO-COMMON-TYPE caught (42804), MERGED-FULL-ONE-COPY caught (COALESCE), PRIV-USING-EQ-UNRECORDED caught (int4eq denied), PRIV-MERGED-CAST-UNRECORDED caught (int8 denied). The gate's own: MERGED-TYPMOD-BLIND (a copy whose type equals the common type needs no conversion, whatever its typmod) is NOT caught by any draft-3 pair and is what draft 3 literally says; PG 17.11 refutes it (R1)
Followups: none

## Verdict in brief

**REWORK**, on `a1e2134d2582aec2a0f6b93eec2f5b31541466ac`. The mechanics are exact, and every PG claim the gate re-observed holds on PG 17.11. There are two defects in the new rules:
- **R1.** §2.4's INNER rule picks the wrong copy, and so returns a wrong value, when the copies differ only in typmod.
- **R2.** §2.4's three- and four-part miss leaves out the USAGE check that PG17 makes.

Both fixes are small, local text changes with one pair each.

## Mechanics
- **Card:** `cards/C-2-SPEC-3.local.md`, sha256 `7249eb305ca1…`, 356 lines, 16 blocks.
- **Base:** `git show nucleus/v3-scaffold:nucleus/v3/docs/C-2-binder.md` has sha256 `7b8664fc…faea8`, 287 lines, as the Base line says. The scaffold is 9471e3ec56ce9bc20f538868aafa29848a859d49.
- **Re-application with the gate's own parser** (`myapply.py`, written independently of `apply_blocks.py`): each Old occurs once in the untouched file and once at its turn, in file order. It gives `blocks 16 lines 297`, sha256 `50ec2c3f7d85f32ee2957df7fb98cebe60c8a052838211fa9fb42da6abfa20db`, with date 2026-11-29. That is **byte-identical** to `HEAD:nucleus/v3/docs/C-2-binder.md`.
- **Scope:** `git diff nucleus/v3-scaffold...HEAD --stat` shows only `nucleus/v3/docs/C-2-binder.md` (22+/12−), which is in Touch only. No protected path is touched. The worktree is clean.
- **Acceptance lines 1–9:** extracted by the gate's own parser and run on a fresh `--no-local` clone at the tip. All 9 pass in the default locale (en_CA.UTF-8) and all 9 pass under `LC_ALL=C`. Line 10 is the fresh-gate below.
- **Planted faults (the gate's own),** each caught:
  - `for RIGHT, the right copy` changed to `the left copy` (lines 5, 7, 9);
  - B6's five-part clause dropped (lines 7, 9);
  - the `int8(int4)` "runs" pair shortened (lines 7, 9).

  The clone was restored to clean afterwards.
- **Fresh-gate:** prefixed `systemd-run --user --scope --quiet -p CPUWeight=10000 --`, with TMPDIR=/var/tmp. Scaffold extract 9471e3ec56ce9bc20f538868aafa29848a859d49.
  Its lines, verbatim (stderr empty; no known load or zombie rows occurred, so none to record, and no re-run was needed):
  ```
  fresh-gate: commit a1e2134d2582aec2a0f6b93eec2f5b31541466ac
  fresh-gate: base 9471e3ec56ce9bc20f538868aafa29848a859d49
  fresh-gate: checks passed (5105 files hashed in 1.58 s)
  fresh-gate: 2 file(s) matched through their eol conversion
  STEP test EXIT=0
  STEP clippy EXIT=0
  STEP fmt EXIT=0
  STEP deny EXIT=0
  STEP wasm32 EXIT=0
  STEP core-paths-selftest EXIT=0
  STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)
  STEP api-surface EXIT=0
  GATE EXIT=0
  ```

## PG 17.11 spot checks (the gate's own runs)
- **How they ran:** through `bench/nbench/bin/nb-podman`, `--network=none`, image `postgres:17@sha256:2d2b8998…`. `version()` = `PostgreSQL 17.11 (Debian 17.11-1.pgdg13+2)`. The scripts and outputs are `g1.sql`/`g1.out` and `g2.sql`/`g2.out` in `~/.cache/nv3-review/gate-C-2-SPEC-3/pg/`. The containers were `--rm`; none is left.
- **FULL USING:** `SELECT a FROM t FULL JOIN u USING (a)` plans `Output: COALESCE(t.a, u.a)`, type integer, rows 1, 2, 3. NATURAL FULL gives the same. With `(SELECT c AS a FROM t) v` it gives `COALESCE((t.a)::bigint, t_1.c)`, type bigint. B5 holds.
- **INNER int4/int8:** `t JOIN (SELECT c AS a FROM t) v USING (a)` outputs `t_1.c`, v's unconverted copy, bigint. The reverse order is the same. LEFT outputs `t.a` (EXPLAIN hides the implicit cast), bigint. RIGHT outputs `u.a`; INNER int4/int4 outputs `t.a`. B5 holds.
- **42883 / 42804:** `t JOIN pt USING (b)` gives 42883 `operator does not exist: text = integer`, FULL too. time against interval gives 42804 `JOIN/USING types time without time zone and interval cannot be matched`, while `'10:00'::time = '1 hour'::interval` resolves (f). B5 holds.
- **Revokes, as r2:**
  - `int4eq` revoked: USING, NATURAL and FULL USING are denied (`permission denied for function int4eq`); `SELECT d FROM t JOIN u ON true` runs.
  - `int8(int4)` revoked: `SELECT a FROM u LEFT JOIN (SELECT c AS a FROM t) v USING (a)` is denied (`function int8`); `SELECT 1 …` and `SELECT v.a …` run. B9 holds.
- **Schema-qualified:**
  - `SELECT * FROM t WHERE s2.t.a = 1`, `SELECT s2.t.x FROM t`, `SELECT s2.t.x FROM s2.t AS t` and `SELECT nosuch.t.a FROM t` give 42P01 `invalid reference … "t"` + DETAIL.
  - `SELECT public.x.a FROM t x` gives DETAIL "x"; `public.s.a FROM (…) s` gives DETAIL "s".
  - `SELECT public.t.a FROM t x` and `SELECT s2.t.x FROM s2.t AS q` give the HINT with the alias.
  - `public.zz.a` gives `missing FROM-clause entry for table "zz"`.
  - `otherdb.public.t.a` gives 0A000; `a.b.c.d.e` gives 42601; `public.t.zz` gives 42703.
  - `postgres.public.t.a`, `s2.t.x, public.t.a FROM s2.t, t` and the correlated `public.t.a` bind. B6 holds, as postgres (but see R2).
- **Same-name relations:**
  - `SELECT x, a FROM s2.t, t` binds (x, a); `*` gives x, a, b, c.
  - `t.x`, `t.a` and `t.*` FROM `s2.t, t`, and `SELECT x FROM s2.t JOIN t ON t.a = 1`, give 42P09 `table reference "t" is ambiguous`.
  - `t, public.t`, `s2.t, t AS t` and `s2.t AS t, t` give 42712; `s2.t JOIN t ON true` binds. B4 holds.
- **§2.5 names (15, by `\gdesc`):** `'1'::text::int4` int4, `a::text::int8` a, `CAST(1 AS double precision)` float8, `'a'::character varying(3)` varchar, `'{1}'::integer[]` int4, `CASE … ELSE a` a, `CASE … THEN a ELSE 1` case, `… ELSE 2::int8` case, `(SELECT 1 AS z)` z, `(SELECT 1::int8)` int8, `(SELECT 1)` ?column?, `int4('5')` int4, `pg_catalog.abs(-1)` abs, `ARRAY(SELECT 1)` array, `int4 '5'::int8` int8; `PREPARE p(text) AS SELECT $1` result_types {text}. B7 holds (see NIT-1).

## Findings

**R1. §2.4/§1.1: the merged column ignores typmod, so INNER can pick the wrong copy and return a wrong value.**
- **What draft 3 says:** a copy is converted "where its type differs" (B2) and "a copy of another type [is] converted to it implicitly" (B5). INNER takes "the copy that needs no conversion". §3.6's common type carries no typmod.
- **What PG17 does:** `buildMergedJoinVar` also relabels a copy whose typmod differs from the common typmod. That typmod is `select_common_typmod`: the copies' typmod when they agree, else −1. INNER's preference tests `IsA(node, Var)`, so a relabelled copy counts as converted.
- **Observed with the doc's own fixture (g2):**
  - `SELECT a FROM t JOIN (SELECT n AS a FROM tv) v USING (a)` plans `Output: ((t.a)::numeric)` and returns `1`, type numeric (no typmod).
  - The reverse, `… FROM (SELECT n AS a FROM tv) v JOIN t USING (a)`, outputs `tv.n` and returns `1.00`.
  - Draft 3, read as written, binds the first to v's copy, since numeric(5,2) is "of" the common type numeric. That returns `1.00`, a wrong answer, and RowDescription's typmod would be 327686 instead of −1.
- **Fix:**
  - Give the merged column the common typmod, and count a typmod difference as a conversion: a relabel, no function, so §5.1 is unchanged.
  - Add the pair above.
  - A mutant (e.g. MERGED-TYPMOD-BLIND) is the author's choice.

**R2. §2.4 B6: on a three- or four-part miss, PG17 checks USAGE on the named schema; draft 3 says 42P01 unconditionally.**
- **The path:** `errorMissingRTE` → `searchRangeTableForRel` → `RangeVarGetRelid(…, missing_ok)` → `LookupExplicitNamespace`, which checks USAGE even with missing_ok.
- **Observed (g1),** as r2 with USAGE on s2 revoked from PUBLIC: `SELECT s2.t.x FROM t` gives **42501 `permission denied for schema s2`**, not 42P01 + DETAIL.
- **Why it is a defect:** B6 says "With no match it fails with 42P01, as `q.c` does (PG17 `errorMissingRTE`)", with no role condition. §5.3 ("a schema named in a statement needs USAGE") may cover it, but draft 3 does not say whether it applies to a column reference's schema, or before the 42P01. C-2a implements B6 literally.
- **Answer to brief item 3:** this is the one place found where a new rule can miss a privilege check that PG17 makes. A successful three-part bind always implies USAGE, because the FROM item needed it, so only the miss path differs.
- **Fix:**
  - State that a three- or four-part reference whose schema exists and lacks the role's USAGE fails with 42501 (§5.3) before the 42P01 forms. A nonexistent schema still takes the DETAIL form (`nosuch.t.a`, observed).
  - Add the r2 pair.

**Privilege sweep: what else was checked, and found consistent with PG17.**
- **INNER, no conversion:** INNER takes the unconverted int8 copy, so with `int8(int4)` revoked `SELECT a FROM u JOIN (SELECT c AS a FROM t) v USING (a)` runs on PG17. Draft 3 records no conversion there.
- **Reads that are denied:** FULL, RIGHT, WHERE-only and ORDER-BY-only reads of a converted merged column, and a nested `… USING (a) JOIN w USING (a)`, are all denied on PG17. All are "reads" under B8.
- **The equality's argument cast** (`numeric(int4)` for int4 = numeric(5,2)) is denied on PG17 even for `SELECT 1`. Draft 3 covers it only by composing §3.5, §1.1 (cast nodes) and §5.1.
- **R1's relabel** has no function, so it is a correctness defect, not a privilege one.

## NITs
- NIT-1: a scalar subquery whose first column is unnamed has the *strong* name `?column?` in PG17 (`te->resname` is set). Observed: `(SELECT 1)::int8` gives ?column?, `CASE WHEN true THEN 1 ELSE (SELECT 1) END` gives ?column?, and `(SELECT 1)::text::int4` gives ?column?. B7's lead clause ("or `?column?` when there is none") lets an implementer treat it as none and give int8, case and int4. Add one of these pairs in the rework.
- NIT-2: say in B8 that an enclosing join's USING comparison "reads" the merged column, and pin the equality's argument casts with a pair (numeric(int4), above). Both are observed on PG17 and implied today only by composition.
- NIT-3: draft 3 is stricter than PG17 where the merged column is read only in an unreferenced subquery select list. `SELECT 1 FROM (SELECT a FROM u LEFT JOIN (SELECT c AS a FROM t) v USING (a)) s` with `int8(int4)` revoked runs on PG17, because the planner prunes it. B8 denies it. This is the same stance as §5.1's operators; a §8 line would record it.
- NIT-4: `'{1}'::_int4` is named `_int4` in PG17 (the name as written), not its element type's name. `_int4` is not a §3.1 spelling, so it is outside the slice. Noted only.
- NIT-5: T-1 (the depth pair binds where PG17 gives 54001) is fine as written, since it is §1.3's stated stance.

## For the rework
Fix R1 and R2 in B2/B5 and B6, with one observed pair each. Fold in NIT-1 and NIT-2 if convenient. Then re-gate. Everything else in draft 3 was verified as listed above, and needs no change.
