Card: C-2-SPEC-3
Class: spec
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-5 (medium)
Gate-session: T3 review sub-agent (Claude session 265d75ca-4dad-4a76-a9f1-063d7b2dd018) for thread 45584af2-e651-490e-862c-3402320cffa3, the independent confirming P gate of card C-2-SPEC-3 after rework (this agent wrote neither the card, its applications a1e2134d and abd9a851, nor the first verdict 1ffec23a, and is not the orchestrator)
Date: 2026-11-29
Gate-exit: GATE EXIT=0
Commit: abd9a851dfa3618d89784ce43b4624a9d003f126
Mutants: spec text, none in code; each judged against its pair as written, the pair observed on PG 17.11 by this gate where it is a PG fact. New in this rework: MERGED-TYPMOD-BLIND caught by both its pairs (INNER int4 x numeric(5,2) plans Output: ((t.a)::numeric) and returns 1, not v's copy; varchar(3) x varchar(5) is character varying, not varchar(3)). The 13 mutants of the first version keep killing pairs under the reworked text (MERGED-INNER-CONVERTED and MERGED-UNCONVERTED re-checked against the typmod rule: the int8 copy has typmod -1, the common typmod is -1, so it still needs no change; SCHEMA-QUALIFIER-IGNORED's pair runs as postgres, the default role, so R2's USAGE clause does not reach it). The gate's own planted doc faults (4) were each caught by Acceptance
Followups: C-2-SPEC-3-F1

## Verdict in brief

**MERGE-WITH-FOLLOWUPS**, on `abd9a851dfa3618d89784ce43b4624a9d003f126`. Both REWORK items of verdict 1ffec23a are fixed, and every rule they touch matches PG 17.11 as this gate re-observed it. All three NITs that called for text are applied, and their pairs hold on 17.11. The mechanics are exact. There is one follow-up, for the card's own open point T-5. It is a gap in §3.6 that predates this card, and it is not a defect of draft 3.

## Mechanics
- **Card:** `cards/C-2-SPEC-3.local.md`, sha256 `78bc28c657d0b3e26506fe1995cc3fb65cca1bea1806b58af7e8ad5bc9e7db1c`, 398 lines, 18 blocks.
- **Base:** `git show nucleus/v3-scaffold:nucleus/v3/docs/C-2-binder.md` has sha256 `7b8664fc…faea8`, matching the Base line. Scaffold `9471e3ec56ce9bc20f538868aafa29848a859d49`.
- **History:** abd9a851's parent is f40f49f9, and f40f49f9's parent is 1ffec23a (the REWORK verdict). f40f49f9 reverts a1e2134d: its doc is `7b8664fc…`, which is draft 2, byte for byte. abd9a851 re-applies on top of it.
- **Own parser:** `apply2.py` in `~/.cache/nv3-review/gate2-C-2-SPEC-3/`, written fresh and independently of `apply_blocks.py`. It checks that each Old occurs once in the untouched file and once at its turn, in file order. It gives `blocks 18`, 298 lines, sha256 `16dfcbc349f4fbe3a7912a7a66657fea987a3bcb26f690db30d1835b4ecfc96b` (date 2026-11-29). That is **byte-identical** to `abd9a851:nucleus/v3/docs/C-2-binder.md`.
- **Scope:** `git diff --stat nucleus/v3-scaffold...abd9a851` shows only `nucleus/v3/docs/C-2-binder.md` (Touch only) and `nucleus/v3/verdicts/C-2-SPEC-3.md` (the earlier verdict, which the gate writes). No protected path is touched. The worktree is clean.
- **Acceptance lines 1–9:** extracted by the gate's own regex from the card, and run on a fresh `--no-local` clone checked out at abd9a851. They pass 9 of 9 in the default locale (en_CA.UTF-8) and 9 of 9 under `LC_ALL=C`. Line 10 is the fresh-gate below.
- **Planted faults (the gate's own),** each committed on the clone and then reset away (the clone is clean at abd9a851):
  - INNER's tie-break changed to "the right one": caught by lines 5 and 7;
  - R2's `otherdb.s2.t.x` 0A000 clause dropped: caught by line 7;
  - "else −1" changed to "else the left copy's typmod": caught by lines 5 and 7;
  - MERGED-TYPMOD-BLIND's definition renamed: caught by lines 4 and 7.

## Fresh-gate
Prefixed `systemd-run --user --scope --quiet -p CPUWeight=10000 --`, with TMPDIR=/var/tmp, and run from a `--no-local` scaffold extract at `9471e3ec56ce9bc20f538868aafa29848a859d49`. Its lines, verbatim:
```
fresh-gate: commit abd9a851dfa3618d89784ce43b4624a9d003f126
fresh-gate: base 9471e3ec56ce9bc20f538868aafa29848a859d49
fresh-gate: checks passed (5106 files hashed in 1.57 s)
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
stderr was empty, and the command exited 0. None of FAST-TRACK §3's known load or zombie rows occurred, and there was no SIGTERM, so there is nothing to record and no re-run was needed. The `--depth 1 --no-local` extract printed scaffold id 9471e3ec56ce9bc20f538868aafa29848a859d49, and it was removed afterwards.

## R1 and R2 on PG 17.11 (the gate's own runs)
- **How they ran:** through `bench/nbench/bin/nb-podman run --rm --network=none`, image `postgres:17@sha256:2d2b8998…f9e3`. `version()` = `PostgreSQL 17.11 (Debian 17.11-1.pgdg13+2)`. The scripts and outputs are `pg/h1.sql`/`h1.out` and `pg/h2.sql`/`h2.out` in `~/.cache/nv3-review/gate2-C-2-SPEC-3/`. The fixture rows are t (1),(2) and tv n = 1.00.

**R1, the merged column's typmod (B5, B2, B13)**

| Statement | PG17 plan output | Type (`\gdesc`) | Rows | Draft 3 |
|---|---|---|---|---|
| `t JOIN (SELECT n AS a FROM tv) v USING (a)` | `((t.a)::numeric)` | numeric | `1` | t's copy converted, `1` ✓ |
| `(SELECT n …) v JOIN t USING (a)` | `tv.n` (relabel) | numeric | `1.00` | v's copy relabelled ✓ |
| `t LEFT JOIN (SELECT n …) v USING (a)` | `((t.a)::numeric)` | numeric | 1, 2 | LEFT copy ✓ |
| `(SELECT n …) v LEFT JOIN t USING (a)` | `tv.n` | numeric | 1.00 | ✓ |
| `t FULL JOIN (SELECT n …) v USING (a)` | `COALESCE((t.a)::numeric, (tv.n)::numeric)` | numeric | 1, 2 | ✓, the doc's literal text |
| `(SELECT n …) v FULL JOIN t USING (a)` | `COALESCE((tv.n)::numeric, (t.a)::numeric)` | numeric | 1.00, 2 | ✓ |
| `t RIGHT JOIN (SELECT n …) v USING (a)` | `tv.n` | — | 1.00 | right copy ✓ |
| `tv JOIN (SELECT v FROM tv) w USING (v)` | `tv.v` | character varying(3) | | neither changes, so left; typmod 3 ✓ |
| `tv JOIN (SELECT v::varchar(5) AS v …) w USING (v)` | `tv.v` (relabel) | character varying | | both change, so left; −1 ✓ |
| the same, reversed | `tv_1.v` (w's, the left) | character varying | | ✓ |
| varchar(3) x (5), LEFT / FULL | FULL: `COALESCE((tv.v)::character varying, …::character varying)` | character varying, both | | ✓ |

- With `numeric(int4)` revoked, as r2: `SELECT 1 FROM t JOIN (SELECT n AS a FROM tv) v USING (a)` → 42501 `permission denied for function numeric`, while `SELECT 1 FROM t JOIN tv ON true` runs. This is B9's pair (NIT-2).

**R2, USAGE before 42P01 (B6)**
- **As r2** (no USAGE on s2):
  - `SELECT s2.t.x FROM t`, `SELECT s2.zz.x FROM t` and `SELECT postgres.s2.t.x FROM t` → 42501 `permission denied for schema s2`;
  - `SELECT otherdb.s2.t.x FROM t` → 0A000 `cross-database references are not implemented: otherdb.s2.t.x` (the database is checked first);
  - `nosuch.t.a` → 42P01 with DETAIL `"t"` (a schema that does not exist goes on to the 42P01 forms);
  - `public.zz.a` → 42P01 `missing FROM-clause entry for table "zz"`.
- **As postgres** (the control): the same three give 42P01. `s2.t.x` and `postgres.s2.t.x` give `invalid reference …` with DETAIL `"t"`, and `s2.zz.x` gives `missing FROM-clause entry for table "zz"`. This is §2.4's 42P01 ladder, unchanged. B6 holds.

**NITs re-observed (h2):**
- **NIT-1:** `(SELECT 1)::int8` and `CASE WHEN true THEN 1 ELSE (SELECT 1) END` are both named `?column?`.
- **NIT-2:** with `int8(int4)` revoked, as r2:
  - `… LEFT JOIN … USING (a)` reading `a` is denied, and so is `… USING (a) JOIN t w USING (a)`;
  - `SELECT 1 …`, `SELECT v.a …` and `… JOIN t w ON true` run.
- **NIT-3 (O-8):**
  - `SELECT 1 FROM (SELECT a::int8 FROM u) s` and the USING form run on PG17, and the `OFFSET 0` form is denied, as O-8 says;
  - as r5, `SELECT 1 FROM (SELECT a FROM u) s` → `permission denied for table u`.

## Findings
- **R1 (1ffec23a): fixed.** B5 states `select_common_typmod`, and a relabel to −1 for a typmod-only difference. INNER now takes the copy that needs neither a conversion nor a relabel, with the left one on a tie. B2 matches. This agrees with `buildMergedJoinVar` (`IsA(l_node, Var)`) and with every row above.
- **R2 (1ffec23a): fixed.** B6 puts the USAGE check (42501) before the three 42P01 forms. It still checks the database (0A000) and five or more parts (42601) first. This matches `errorMissingRTE` → `RangeVarGetRelid` → `LookupExplicitNamespace` on a schema that exists, and the observations above.
- **NITs 1–3: applied and observed. NIT-4:** no change needed, as the first gate ruled.
- **T-5 ruling:**
  - **Acceptable as an open point; it need not be in this draft.** §3.6's text is unchanged from draft 2 and is silent on typmod, so this card neither introduces the gap nor contradicts PG17 anywhere. B5 states its own typmod rule for the merged column alone, and that rule agrees with what §3.6 will need. The fix belongs to §3.6, outside R1's scope.
  - **It is still a real spec gap.** §1.1 items 3–4 require a typmod on every node and output column, and draft 3 gives no rule for UNION, INTERSECT, EXCEPT, CASE, COALESCE, GREATEST, LEAST, VALUES or ARRAY. A later card must close it, so it is follow-up C-2-SPEC-3-F1 below.
  - **Re-observed here:** UNION, COALESCE, CASE and VALUES over varchar(3) give varchar(3); UNION and COALESCE mixing varchar(3) and varchar(5) give varchar.
- NIT: the card's heading "Rework 2: verdict 1ffec23a" counts reworks differently from the brief, which calls this REWORK 1. The card's Status line explains its own count, so nothing is wrong.

## Follow-ups
- **C-2-SPEC-3-F1 — §3.6, the typmod of a common-type result.**
  - **The gap:** draft 3's §3.6 gives no typmod for the result of UNION, INTERSECT, EXCEPT, CASE, COALESCE, GREATEST, LEAST, VALUES or `ARRAY[…]`, although §1.1 requires one on every node and output column.
  - **PG17's rule:** `select_common_typmod` keeps the inputs' typmod when all of them are of the common type with one typmod, and otherwise gives −1. Observed on 17.11:
    - `SELECT v FROM tv UNION SELECT v FROM tv`, `COALESCE(v, v)`, `CASE WHEN true THEN v ELSE v END` and `VALUES ('a'::varchar(3)), ('b'::varchar(3))` give varchar(3);
    - `… UNION SELECT v::varchar(5) FROM tv` and `COALESCE(v, v::varchar(5))` give varchar (`pg/h2.out`; the card's `pg/q21`).
  - **The card:** a spec card adds the rule to §3.6, with these pairs and a mutant (for example COMMON-TYPMOD-DROPPED, which always gives −1). It should land before C-2a's output typmods are pinned by the adapter card's differential tests.
