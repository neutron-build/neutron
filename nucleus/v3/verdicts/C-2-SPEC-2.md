Card: C-2-SPEC-2
Class: spec
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-5 (high)
Gate-session: T3 review sub-agent for thread 45584af2-e651-490e-862c-3402320cffa3, the independent P gate of card C-2-SPEC-2 (this agent wrote neither the card, nor its application aab0ec97, nor the amendments, and is not the orchestrator)
Date: 2026-11-28
Gate-exit: GATE EXIT=0
Commit: aab0ec974d76caab0565933713ee4613fdf907bc
Mutants: spec text, none in code. The 11 new named mutants were judged by reading against their pairs: INPUT-TYPMOD caught, LENGTH-NODE-DROPPED caught, LENGTH-EXPLICIT-LOST caught, STAGED-AS-SYNTAX caught, OPERATOR-BOUND-OFF caught, DEPTH-COUNTS-TOTAL caught, DEPTH-ADDS-AT-ENTRY caught, NEST-LIMIT-RAISED caught, SPINE-RECURSIVE caught only if the binder's debug frame per chain level is over about 210 bytes (NIT-4), OR-NOT-FLATTENED caught, PRIV-USING-LEFT-UNRECORDED caught (this gate re-observed the r5m pair). The gate's own: BRACKETS-UNCOUNTED UNCAUGHT, WORDS-ANDOR-ONLY UNCAUGHT, GROUPS-SUMMED UNCAUGHT (all three: C-2-SPEC-2-F1); NEST-LIMIT-LOWERED (limit 32) caught (abs 46 pair)
Followups: C-2-SPEC-2-F1

## Verdict in brief

**REWORK**, on `aab0ec974d76caab0565933713ee4613fdf907bc`, for one spec defect, RW-1. §1.3's nesting rule says that every statement past the pinned parser's nesting limit fails with 54001, and that NOT nests to 47. On `sqlparser` 0.64.0 neither holds:
- For NOT, CASE and `= ANY(ARRAY[…])`, the pin swallows its own `RecursionLimitExceeded` and returns an ordinary syntax error, so the parse step cannot tell those refusals from 42601.
- At 47, `SELECT NOT … NOT a FROM t` is not refused. It parses with another meaning: 46 NOTs over a column named `not`, aliased `a`.

Everything else holds:
- The mechanics are exact: my own applier reproduces the doc byte for byte, and Acceptance 1–11 pass in both locales.
- Every PG 17.11 claim the brief named was re-observed and matches.
- The E-2 and E-4 rulings are sound.
- Fresh-gate is clean.

The defect is in text the card wrote, and the fix is small, so this is REWORK, not ESCALATE.

## Gate run

- **Scaffold extract** (GATE-PROMPT step 1), into `/var/tmp/tmp.HR7IQ0dVsw` (TMPDIR under /var/tmp). The shallow `--no-local` clone printed **17f5ee9242d853b4728155c6cd39cc1fb6508505**. There was no `EXTRACT FAILED` line.
- **The run**, from `~/Workspace/neutron-v3`: `systemd-run --user --scope --quiet -p CPUWeight=10000 -- env PATH=$HOME/.cargo/bin:$PATH CARGO_TARGET_DIR=$HOME/.cache/nv3-target/gate-C-2-SPEC-2 TMPDIR=/var/tmp bash "$fg/fresh-gate.sh" aab0ec974d76caab0565933713ee4613fdf907bc`. The scope started. Stdout and stderr went separately to `~/.cache/nv3-review/gate-C-2-SPEC-2/fg.out` and `fg.err`.
- **Its lines, verbatim:**
  - `fresh-gate: commit aab0ec974d76caab0565933713ee4613fdf907bc`
  - `fresh-gate: base 17f5ee9242d853b4728155c6cd39cc1fb6508505`
  - `fresh-gate: checks passed (5094 files hashed in 4.90 s)`
  - `fresh-gate: 2 file(s) matched through their eol conversion`
  - `STEP test EXIT=0`, `STEP clippy EXIT=0`, `STEP fmt EXIT=0`, `advisories ok, bans ok, licenses ok, sources ok`, `STEP deny EXIT=0`, `STEP wasm32 EXIT=0`, `STEP core-paths-selftest EXIT=0`
  - `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)`
  - `api-surface: no files in scope`, `STEP api-surface EXIT=0`
  - the literal last line: `GATE EXIT=0` (process exit 0; `fg.err` empty)
- **Known load rows (FAST-TRACK §3):** none failed, so the enforcement step was not re-run. The only slow-test notices were "has been running for over 60 seconds" lines, and every test passed.
- `$fg` was removed afterwards.

## Mechanics

- **Scope.** `git diff --stat nucleus/v3-scaffold...HEAD` lists only `nucleus/v3/docs/C-2-binder.md` (34+, 17−), the card's one Touch only path. The tip is one commit on 17f5ee92, the worktree is clean, and nothing is in a protected path.
- **The doc.** The base doc is sha256 `7eadefb1…5312` (the Base line). The tip doc is `517840deb526515a294ca43e2a39c2e87549859b7b4e6c61a022343cd11e5f57`, 278 lines. Card sha256: `07abc2a65474c8e5edd209d51100c3b6b0739c0e9cdaf9d8d95ad0718784be76`.
- **My own applier** (`gate-C-2-SPEC-2/mech/myapply.py`, written without reading `apply_blocks.py`) does the following:
  - parses the card's 17 blocks itself;
  - checks that each Old occurs once in the untouched file, in file order and without overlap;
  - replaces `<date>` with 2026-11-28.

  The result is **byte-identical** (`cmp`) to the tip's doc.
- **Acceptance 1–11.** I parsed them from the card myself and ran each with `/bin/sh -c` on a fresh `--no-local` clone at the tip. They pass 11 of 11 in the default locale (en_CA.UTF-8) and 11 of 11 under `LC_ALL=C`. Line 12 is the fresh-gate run above.
- **My own planted faults,** each caught (failing lines in parentheses): "NOT to 47" changed to 46 (9, 11); a trailing newline (9, 11); the release stack floor changed from 2 MiB to 1 MiB (7, 9, 11). The clone was restored clean.

## PG 17.11 checks

These ran through `nucleus/v3/bench/nbench/bin/nb-podman`, on the pinned image `postgres:17@sha256:2d2b8998…`, with `--network none` and `--rm`. The script is `gate-C-2-SPEC-2/pg/gen.py` and the output is `pg/q2.out` (`PostgreSQL 17.11 (Debian 17.11-1.pgdg13+2)`).

**Housekeeping.**
- A first run (`q.out`) held a 400,000-term `SELECT count(*) … OR …` without an index. It was still running after more than 16 minutes, and `pg_cancel_backend` did not stop it.
- I removed that container (`podman rm -f`) and re-ran with the card's own form at 100,000 terms (`SELECT 1 FROM t WHERE …`).
- The card's record (`pg/q9.out`) shows the 400,000-term form finishing in 44.7 s, so the doc's 400,000 claim rests on that record, not on this gate.
- Both containers are gone.

| Claim | Observed by this gate |
|---|---|
| 54001 for an over-deep statement, and its condition name | `SELECT 1 + … + 1` with 5,000 `+` gives `54001: stack depth limit exceeded`, HINT `max_stack_depth`, at `check_stack_depth`; 4,000 `+` runs. `EXCEPTION WHEN statement_too_complex` catches SQLSTATE 54001, and `program_limit_exceeded` catches 54000. |
| 6,000 inside plus 6,000 after | 54001 |
| A 20,000-row INSERT, IN with 20,000 elements, a large OR | `INSERT 0 20000`; IN with 20,000 runs; an OR of 100,000 terms runs; an OR of 5,001 terms runs |
| PREPARE and EXECUTE with a typmod | `PREPARE p1`, `p2` and `p3` all succeed and are listed in `pg_prepared_statements`. Then `EXECUTE p1` gives 22001 `value too long for type character varying(3)`, `EXECUTE p2` gives `abc`, and `EXECUTE p3` gives 22003 `numeric field overflow` with the doc's DETAIL. `'abc   '` is inserted as `abc`, length 3. |
| D-6's trees (`debug_print_parse`) | For `'abcdef'::varchar(3)`: FUNCEXPR 669, funcformat 1, args a varchar Const with typmod −1, int4 7, and bool true. For `INSERT … ('abcd')`: the same with funcformat 2 and bool false. For `'1 day 02:03:04.5678'::interval(1)`: a Const with typmod 2147418113 and no FUNCEXPR. `(a=0 OR a=1) OR a=2` gives one OR of three arguments; `a=0 OR (a=1 OR a=2)` gives a nested OR. |
| `FOR UPDATE OF t, u` | Runs (0 rows), as does `… OF t FOR UPDATE OF u`. `count(*) … FOR NO KEY UPDATE` and `… FOR KEY SHARE` give 0A000 `… is not allowed with aggregate functions`. `(SELECT 1) WITH ORDINALITY` gives 42601 `syntax error at or near "WITH"`. `DELETE … WHERE CURRENT OF c` gives 34000. |
| The `r5m` pair | As `r5m` (SELECT on `u`, SELECT (b) on `t`): `USING (a)` and `NATURAL JOIN` give 42501 `permission denied for table t`, and `ON true` runs |
| Nesting in PG17 | 1,000 nested `abs(` runs; 10,000 parentheses give 42601 `memory exhausted at or near "("` |

## Findings

### RW-1 (defect): §1.3's nesting rule does not hold on the pin

These were measured with a probe crate on `sqlparser =0.64.0`, PostgreSqlDialect, `with_recursion_limit(50)`. Sources are in `gate-C-2-SPEC-2/probe/src/bin/{nestvar,notast,fallback}.rs` and outputs in the matching `.txt` files. The error *variant* was checked, not just Ok or Err.

**1. Admitted, but with another meaning.** At 47, `SELECT NOT … NOT a FROM t` parses as 46 `NOT`s over `Identifier("NOT")` with alias `a`. `SELECT NOT×47 true` parses the same way, with alias `true`. At 46, a real 46-level NOT is built. In WHERE, 46 parses correctly and 47 is a syntax error.

So the doc's "NOT to 47" (from `e2/nest_stack.out`, which recorded Ok or Err only) is wrong. A real NOT nesting stops at 46, and the 47th level is accepted silently with another meaning. A binder following draft 2 would answer 42703 `column "not" does not exist`, where PG17 runs the statement. If a relation had a column `"not"`, it would return a wrong value.

**2. Refused, but not as a nesting refusal.** Past the limit, the pin returns `ParserError("Expected: end of statement, …")`, not `RecursionLimitExceeded`, for:
- NOT, from 48;
- CASE (`CASE WHEN true THEN … END`, and its ELSE form), from 47;
- `1 = ANY(ARRAY[` nesting, from 24.

The pin does return `RecursionLimitExceeded` for parentheses, `abs(`, `coalesce(`, CAST, unary minus, INTERVAL, ARRAY, ROW, BETWEEN, `substring`, nested joins, parenthesized queries, and FROM, EXISTS, IN and scalar subqueries. So §1.3's pairs (`abs` 46/47, FROM subqueries 23/24) are unaffected.

**3. Why this is a defect.**
- §1.3 says "A statement past it fails with DETAIL `The statement nests more deeply than the parser allows.`", and §4 says "a refusal at the parser's nesting limit stays 54001".
- For the shapes in point 2, the parse step only sees a syntax error. Under §4's own rule it must then answer 42601 with the parser's message.
- So, as written, the rule cannot be met for NOT, CASE and `= ANY`. The doc also lists CASE among the shapes that "nest to 46", which implies 54001 at 47.

**Safety is not affected.** The recursion counter still stops the descent, so the swallowed errors produce a shallow tree or an error, never a deeper stack.

**4. What the rework must do** (the design is the author's choice):
- (a) Correct "NOT to 47" to 46.
- (b) Record the NOT×47 misparse, and rule on it. Either refuse it, for example with a token-level bound on NOT and CASE nesting kept below the parser's limit, or carry it as an open point under I-BIND-SURFACE.
- (c) Say what the parse step answers past the limit for the shapes the pin reports as syntax errors. Either accept 42601 there and record it, or specify a detection the parse step can actually make.
- (d) Add a pair for whichever ruling is chosen.

**Related, but not caused by this card:** the pin also parses `SELECT NOT NOT FROM t` as `NOT NOT "FROM" AS t` at depth 2. Reserved words are taken as identifiers regardless of the limit. C-2a's I-BIND-SURFACE should know of this (NIT-5).

## Rulings on the brief's items 3 and 4

**Item 3: is staging the lock forms with 0A000 right for a PG-compatible replacement?** Yes, as an interim measure.
- An exact 0A000 is honest. It never takes a weaker row lock than the one asked for, which is the danger a rewrite has, because `LockClause` has no span.
- I confirmed that `LockClause { lock_type: Update|Share, of: Option<ObjectName> }` and `parse_lock` are as the card says.
- Detection runs only on the parser's error path, so it cannot fire on a statement that parses. The pin rejected the OF list in all 9 forms I tried: top level, lower case, NOWAIT, SKIP LOCKED, a qualified name, a FROM subquery, an INSERT … SELECT, an IN subquery, and VALUES. The legal neighbours parse: `FOR UPDATE OF t FOR UPDATE OF u`, and a scalar subquery with one OF followed by a comma.
- The plan to move the pin is sound. A spec card re-measures §1.3's limits and returns the strengths with their restriction pairs.
- There is no safer choice short of a fork. An ordinal mapping of rewritten lock clauses onto `Query.locks` is possible, but it is fragile, so I agree it should not be used.
- **Owner-level:**
  - the upstream pull requests for the OF list and for WHERE CURRENT OF (outward-facing);
  - any vendoring or `[patch]` fork, which `deny.toml`'s `allow-git = []` forbids, and which I do not recommend.
- Priority: FOR NO KEY UPDATE is what ORMs emit for "no key" locking (for example Django's `select_for_update(no_key=True)`; this is my recollection, not checked). The pin move that returns the two strengths should therefore come early.
- I did not check upstream's PR 2988 myself (no network); that rests on the card's record.

**Item 4: the depth rule.**
- **Can it refuse a legitimate statement?** Yes, by design: an OR of more than 5,000 terms, 47 nested parentheses, `abs(` or CASE, and 24 nested subqueries, all of which PG17 runs.
- **There is one refusal the doc does not record.** Searched-CASE branches and JOIN … ON conditions are not comma segments. So `CASE WHEN a = 0 THEN 0 WHEN a = 1 …` with more than 10,000 branches is refused, although PG17 runs 20,000 branches (observed here) and the pin parses 200,000 flat in 2.2 s (NIT-1).
- **Can a hostile statement still crash the process?** I found no route:
  - Every recursion in the pin goes through one of its six guarded entry points (`parse_statement`, `parse_subexpr`, `parse_data_type_helper`, `parse_query`, `parse_table_factor`, `parse_interval`).
  - Dots are a flat `Vec` (`parse_compound_expr`). INTERVAL is guarded.
  - At the nesting limit, 17 shapes at depths up to 60 parse or fail in under 2 ms each, so there is no exponential backtracking.
  - Flat inputs (IN, VALUES, searched CASE, dots, select lists, joins) grow near-linearly up to 200,000 elements. The 200,000 rows were noisy under fresh-gate's load.
  - The depth pass is linear.
- **Remaining risks:**
  - The binder's own frames are unmeasured until C-2a's `t_bind_limits` runs, which the card says.
  - The `[`/`]` and operator-word parts of the bound are load-bearing, and no pair tests them (F1).

## Follow-up

- **C-2-SPEC-2-F1** (a test-plan gap; it can be folded into the rework). Three mutants of §1.3's operator depth survive every pair in `t_bind_limits`:
  - **BRACKETS-UNCOUNTED**: the `[` and `]` of a group are not operator tokens. The card measured subscript chains aborting at 20,000 in a debug build on 2 MiB, and statements of that kind would pass the bound.
  - **WORDS-ANDOR-ONLY**: only AND and OR are counted among the words. UNION, IS and COLLATE chains then pass.
  - **GROUPS-SUMMED**: a segment adds the depths of its groups instead of taking the greatest. This over-refuses: an OR of AND groups is refused near 2,500 groups instead of 9,999.

  Add pairs for:
  - a subscript chain over the bound (it is outside the slice, but the depth pass runs before the binder);
  - a word chain other than AND and OR (for example `x IS NULL IS NULL …`);
  - `SELECT count(*) FROM t WHERE (a = 0 AND b = 'x') OR …`, which binds with 9,998 groups and fails with 9,999, as the "Observed" bullet already measures.

  Name the three mutants.

## NITs

- NIT-1: §1.3's "Observed" bullet should record that searched-CASE branches and JOIN … ON conditions count toward the depth: a searched CASE of more than 10,000 branches is refused, and PG17 runs 20,000. Alternatively, a later draft could make WHEN, THEN and ELSE divide segments inside CASE … END; the pin's CASE keeps its branches in a `Vec`.
- NIT-2: the card says "B4, B9, B15 and B17 insert after their Old". B10 and B11 also keep their Old as a prefix, and B17 is not a pure insert-after (it splits O-5 from the Changelog). This has no effect on the result.
- NIT-3: the Changelog says "The slice narrows by the two lock strengths and OF lists …; no other rule is weakened". §1.3's limits also refuse statements that draft 1 did not limit, so name them there.
- NIT-4: SPINE-RECURSIVE is killed only if a recursive walk's debug frame exceeds about 210 bytes per level: the pin's own drop of a 20,000-operator chain fits in 2 MiB. Prefer a pair that cannot depend on frame size, for example 10,000 `+` on a thread with a smaller stack, or a structural check.
- NIT-5: the pin takes reserved words as identifiers or aliases where PG17 does not (`SELECT NOT NOT FROM t` parses at depth 2 as `NOT NOT "FROM" AS t`). Worth a line in §4 or §8 for C-2a.
- NIT-6 (T-4): as I recall, Rust's wasm32 targets link with a 1 MiB stack by default, so D-5 must raise it. I have not checked this.
