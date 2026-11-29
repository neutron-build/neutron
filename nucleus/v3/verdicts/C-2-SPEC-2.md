Card: C-2-SPEC-2
Class: spec
Card-gate: P
Verdict: MERGE
Gate-tier: P
Gate-model: claude-opus-5-5 (medium)
Gate-session: T3 review sub-agent 1ea08650-b694-4212-b69c-abd8b1868757 for thread 45584af2-e651-490e-862c-3402320cffa3, the independent confirming P gate of card C-2-SPEC-2 after rework 1 (this agent wrote neither the card, nor its applications aab0ec97 and 6702cc6e, nor the first verdict 64e358f4, and is not the orchestrator)
Date: 2026-11-28
Gate-exit: GATE EXIT=0
Commit: 6702cc6ec684257c64b46ee89abc8f726caee74f
Mutants: spec text, none in code; judged against their pairs, the four rework mutants also on a probe of the pin. STRICT-DIALECT-OFF caught (probe: PG dialect parses 47 NOTs, 47 CASEs and 24 = ANY levels give 42601-class syntax errors), BRACKETS-UNCOUNTED caught (subscripts 5,001), WORDS-ANDOR-ONLY caught (IS NULL 10,001), GROUPS-SUMMED caught (AND groups 9,998), CASE-NOT-SPLIT caught (20,000-branch CASE); SPINE-RECURSIVE caught (512 KiB pair, NIT-4 closed). The gate's own: RESERVE-NOT-CASE-ONLY (dialect reserves only NOT and CASE) caught by the = ANY 23/24 pair (probe: 24 levels still give "Expected: :, found: ="); RESERVE-R-ONLY (dialect reserves the 77 words alone, dropping the PostgreSQL dialect's own list) equivalent on every input tried (no pair can catch it; see NIT-1)
Followups: none

## Verdict in brief

**MERGE**, on `6702cc6ec684257c64b46ee89abc8f726caee74f` (d6998e45 reverts aab0ec97; 6702cc6e re-applies the reworked card). RW-1, C-2-SPEC-2-F1 and NIT-1 of the first verdict are resolved. The resolution was checked on the pin with the gate's own probe and against PG 17.11.

## Mechanics
- **Card:** sha256 `dd6bdfc9…56e5`, 398 lines, 15 blocks.
- **Doc at tip:** sha256 `7b8664fc98a677956c7cd9150737238afc370b1c95838115b1d72df4be3faea8`, 287 lines. This equals the card's dry-run result.
- **Scope:** `git diff nucleus/v3-scaffold...6702cc6e` touches only `nucleus/v3/docs/C-2-binder.md` (numstat 43/17) and this verdict file. Both are allowed. No protected path is touched.
- **Acceptance lines 1–11:** extracted by the gate's own parser and run on a fresh `--no-local` clone at the tip, in the default locale (en_CA.UTF-8) and under `LC_ALL=C`. All 11 pass in both.
- **Planted faults:** three, each caught by lines 7 and 9:
  - "nest to 46" changed to 47;
  - the CASE/END group clause dropped;
  - "(observed)" dropped from the dialect sentence.

  The clone's tree was restored to clean afterwards.
- **Fresh-gate:**
  - prefixed with `systemd-run --user --scope -p CPUWeight=10000`, TMPDIR=/var/tmp;
  - scaffold extract 17f5ee9242d853b4728155c6cd39cc1fb6508505.

  Its lines:
  ```
  fresh-gate: commit 6702cc6ec684257c64b46ee89abc8f726caee74f
  fresh-gate: base 17f5ee9242d853b4728155c6cd39cc1fb6508505
  fresh-gate: checks passed (5095 files hashed in 1.68 s)
  fresh-gate: 2 file(s) matched through their eol conversion
  STEP test EXIT=0 / clippy EXIT=0 / fmt EXIT=0 / deny EXIT=0 / wasm32 EXIT=0 / core-paths-selftest EXIT=0
  STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)
  STEP api-surface EXIT=0
  GATE EXIT=0
  ```
  stderr was empty. No FAST-TRACK §3 known load or zombie rows appeared. The host load average was about 25 during the run.

## RW-1: resolved on the pin
**The probe.** The gate built its own probe, `~/.cache/nv3-review/gate2-C-2-SPEC-2/probe`:
- `sqlparser =0.64.0`, `std` only, release build on a 64 MiB thread.
- `Strict(PostgreSqlDialect)` was generated from `dialect/postgresql.rs`. It forwards all 64 methods that `impl Dialect for PostgreSqlDialect` overrides, plus `dialect()`.
- `is_reserved_for_identifier` = the PostgreSQL dialect's own answer OR the PG17 catcode-R words.
- The word list was fetched by the gate from the pinned image: `pg_get_keywords()`, 78 words with catcode R. 77 of them are pin keywords; ANALYSE is not. Both counts match D-8.
- The recursion limit is the default 50.
- Only one place in the pin reads `is_reserved_for_identifier`: `parser/mod.rs:1954`, in the `Err` arm of the reserved-word prefix. So only the recovery of a construct that failed can change.

**Shapes, the PostgreSQL dialect → Strict.**

| Shape | Last depth that parses (both dialects) | At the next depth and beyond, PG → Strict |
|---|---|---|
| NOT, select list | 46 | at 47, PG **parses (the misparse)** → RecursionLimitExceeded; from 48, "Expected: end of statement" → RecursionLimitExceeded |
| NOT in WHERE | 46 | syntax error → RecursionLimitExceeded |
| CASE in a select list, in WHERE, with ELSE | 46 | syntax error at col 18/28 → RecursionLimitExceeded |
| `= ANY (ARRAY[…])` | 23 | "Expected: :" → RecursionLimitExceeded |
| NOT over CASE | 23 | syntax error → RecursionLimitExceeded |
| `NOT a = ((…))` (the enclosing case D-8 names) | 44 | syntax error → RecursionLimitExceeded |
| `abs(`, parentheses | 46 | RecursionLimitExceeded either way |
| FROM subqueries, EXISTS | 23 | RecursionLimitExceeded either way |

At every depth up to the limit, the two dialects give identical ASTs (Debug hash). §1.3's numbers hold exactly: NOT and CASE nest to 46, and `= ANY` and subqueries to 23. Past each limit, every shape now gives the parser's nesting refusal, so 54001 is reachable as written.

**Below the limits, nothing changes for the doc.** The gate extracted every code-quoted statement in the tip's doc that has no ellipsis: 82 of them, its own extraction. 80 give the same AST under both dialects. The other two are `SELECT NOT , 1` and `SELECT CASE , 1`, which §1.3 itself names. The author's 300-line corpus gives 298 the same and the same two different.

The gate's own 42-statement set covered:
- current_*, user, session_user and system_user;
- CAST, ARRAY, quantified comparisons, quoted reserved names, `t.all`, FOR UPDATE OF, FETCH, FILTER, trim, overlay, substring, extract, interval, EXISTS;
- reserved words used bare.

In that set, only `SELECT case FROM t` and `SELECT cast FROM t` changed, besides the two above. PG 17.11 gives 42601 for all four (observed, network off). Every difference moves toward PG17.

**T-7 ruling: accepted.** PLAN-v3 §3.6 (line 262) says "the `sqlparser` crate, PostgreSQL dialect". The wrapper keeps that dialect's behaviour:
- It reports the PostgreSQL dialect's `TypeId`, so the parser's `dialect_of!(… PostgreSqlDialect)` paths apply.
- It forwards every override.
- It changes only the recovery after a reserved-word prefix fails, and it changes it to PG17's own grammar rule.

It uses the crate's public `Dialect` trait, with no fork and no git source. This is a configuration of the PostgreSQL dialect, not a different dialect. The 42601 fallback is not needed.

## F1, CASE-NOT-SPLIT and NIT-1
**The pairs.** Each mutant was checked against its pair as written in §6:
- BRACKETS-UNCOUNTED: with `[`/`]` uncounted, 5,001 subscripts have depth 0. They pass the depth pass and reach the binder's 0A000, where the pair wants the operator DETAIL.
- WORDS-ANDOR-ONLY: 10,001 IS would have depth 0, so it binds where it must fail.
- GROUPS-SUMMED: 9,998 AND groups would sum far past 10,000, so the binding pair fails.
- CASE-NOT-SPLIT: a 20,000-branch CASE would hold 20,000 `=` in one segment, so it is refused where it must bind.

**Arithmetic from §1.3's rule.** The gate recomputed each depth:
- OR chain: 5,000 terms gives 9,999; 5,001 gives 10,001.
- AND groups: 9,998 gives 9,997 + 3 = 10,000; 9,999 gives 10,001.
- IS NULL: 10,000 / 10,001.
- Subscripts: 5,000 gives 10,000.
- IN list: 2. VALUES: 1. 20,000-branch CASE: 1.
- 6,000 + 6,000: 12,000.

All match the doc.

**PG 17.11 spot-checks** (pinned image `postgres:17@sha256:2d2b8998…f9e3`, through nbench's `nb-podman run --rm --network=none`):
- `SELECT a IS NULL … FROM t` fails with 54001 at both 10,000 and 10,001 IS. This matches "fails at 10,000".
- The OR of 9,999 `(a = i AND b = 'x')` groups runs.
- A searched CASE of 20,000 branches runs. NIT-1 is closed: draft 2 binds it.
- NOT×47, NOT×48, CASE×47 and `= ANY`×24 all run in PG17. This matches "PG17 runs each at 1,000", and these are the shapes the system now refuses with its own 54001.

## Findings
None blocking.

- NIT-1: §1.3's dialect bullet says the 78 words "are reserved for identifiers". It does not say whether the PostgreSQL dialect's own list (EXISTS, STRUCT, TRIM; INTERVAL excepted) stays reserved as well. The probe built it as a union. The R-only variant gave identical results on every shape and on all three corpora, so the choice has no observed effect. C-2a's card may want to name it.
- NIT-2: JOIN … ON conditions form one segment, so a statement whose join conditions hold more than 10,000 operators is refused. PG17 would run such a join. The doc records this as a deliberate limit, which is acceptable as written.

## Scratch
- `~/.cache/nv3-review/gate2-C-2-SPEC-2/`: `probe/` (the wrapper and the shapes), `probe_m/` (the gate's two dialect mutants), `shapes.txt`, `corpus_*.sql`, `pg/`, `pgkw/`, `pg2/` (PG 17.11 runs), `mech/` (Acceptance and planted faults), `fg.out` and `fg.err`.
