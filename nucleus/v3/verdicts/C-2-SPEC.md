Card: C-2-SPEC
Class: spec
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-5 (high)
Gate-session: T3 review sub-agent for thread 45584af2-e651-490e-862c-3402320cffa3 (an independent P gate; this agent wrote neither the card, nor its application a7724a81, nor any earlier verdict, and is not the orchestrator)
Date: 2026-11-28
Gate-exit: GATE EXIT=0
Commit: a7724a814953feca70081273b72cffc56040a3f9
Mutants: spec text, none in code. The doc's 26 named mutants were judged by reading against their §6 pairs: 24 caught as stated; GROUP-BY-OUTPUT-FIRST caught, but with a different outcome from the one the doc states (NIT-1); CAST-STEP-FIRST is UNCAUGHT, because it is equivalent on its pair under PG17's own step 3 (RW-6). The gate's own mutants against §5, each a missed check that PG17 makes (observed on 17.11, below): PRIV-USING-UNRECORDED UNCAUGHT; PRIV-ARBITER-UNRECORDED UNCAUGHT; PRIV-EXCLUDED-UNRECORDED UNCAUGHT; PRIV-BIND-ROLE UNCAUGHT; PRIV-WHERE-UNRECORDED UNCAUGHT; PRIV-OPFUNC-UNRECORDED UNCAUGHT; PRIV-DEFAULT-COL-UNRECORDED UNCAUGHT
Followups: C-2-SPEC-F1, C-2-SPEC-F2

## Verdict in brief

**REWORK**, on `a7724a814953feca70081273b72cffc56040a3f9`. The mechanics are clean: scope is exactly the two files, Acceptance lines 1–9 pass in both locales, and the doc's cast table, type rows, resolution and common-type outcomes match PG 17.11 wherever this gate re-ran them. The privilege part (§5, tier R), however, leaves out three checks that PG17 makes, and so does its test plan. Each is a missed check, which is a security defect:
- the columns read by a USING or NATURAL join;
- the ON CONFLICT arbiter columns and the columns its DO UPDATE reads, `excluded` included;
- the target columns that are given DEFAULT in INSERT.

None of §5's tests catches a check made against the binding role instead of the current role, a WHERE read left out of the record of an UPDATE or a DELETE, or an operator's function left unrecorded. Two defects in the F part make pairs unpassable or a mutant equivalent: `count(a)` has no resolution path under the doc's own fixture rule, and CAST-STEP-FIRST cannot fail its pair. E-1 is a refinement, not a conflict (ruled below).

## Gate run

- **Scaffold extract** (GATE-PROMPT step 1): the shallow `--no-local` clone of `nucleus/v3-scaffold` printed **f7e6c715bcad079814eac363232528d0aac72ab9**, with no `EXTRACT FAILED` line. The ref later advanced to fe8418ff (NB-2's merge); `git diff --stat f7e6c715 fe8418ff -- nucleus/v3/docs/` is empty, so the card's anchors still hold.
- **The run:** `systemd-run --user --scope --quiet -p CPUWeight=10000 -- env PATH=$HOME/.cargo/bin:$PATH CARGO_TARGET_DIR=$HOME/.cache/nv3-target/gate-C-2-SPEC bash "$fg/fresh-gate.sh" a7724a814953feca70081273b72cffc56040a3f9`, from `~/Workspace/neutron-v3`. Stdout and stderr were captured separately in `~/.cache/nv3-review/gate-C-2-SPEC/fg1.out` and `fg1.err`.
- Its lines, verbatim:
  - `fresh-gate: commit a7724a814953feca70081273b72cffc56040a3f9`
  - `fresh-gate: base f7e6c715bcad079814eac363232528d0aac72ab9`
  - `fresh-gate: checks passed (5015 files hashed in 2.54 s)`
  - `fresh-gate: 2 file(s) matched through their eol conversion`
  - `STEP test EXIT=0`, `STEP clippy EXIT=0`, `STEP fmt EXIT=0`, `STEP deny EXIT=0`, `STEP wasm32 EXIT=0`, `STEP core-paths-selftest EXIT=0`
  - `gate: enforcement-tests runs: the change touches the tooling: nucleus/v3/docs/README.md`, then `test-enforcement: all passed`, `STEP enforcement-tests EXIT=0`
  - `STEP api-surface EXIT=0`
  - the literal last line: `GATE EXIT=0` (process exit 0; `fg1.err` empty; no `not ok` line)
- **Known load rows (FAST-TRACK §3):** none failed, so no re-run was needed. The enforcement step ran, because docs/README.md is on gate.sh's tooling list.
- `$fg` was removed afterwards.

## Mechanics

- **Scope.** `git diff nucleus/v3-scaffold...HEAD --stat` touches only `nucleus/v3/docs/C-2-binder.md` (+244) and `nucleus/v3/docs/README.md` (+4/−1). Both are in Touch only, and nothing protected is touched. The tip is one commit on f7e6c715. The doc's sha256 is 3d8adaf5…a3d, as the card's Dry run states. The card's sha256 is 7d552586…277e.
- **Acceptance lines 1–9**, taken by the runner's own `parse_card` (`id=C-2-SPEC`, 2 Touch only paths, 10 lines, `validate_card` → None), run by `/bin/sh -c` in the worktree: 9 of 9 pass in the default locale, and 9 of 9 under `LC_ALL=C` (`~/.cache/nv3-review/gate-C-2-SPEC/acc.out`). Line 10 is the fresh-gate run above.

## Observations on PostgreSQL 17.11 (this gate's own)

The pinned image `docker.io/library/postgres:17@sha256:2d2b8998…f9e3` ran through nbench's `bin/nb-podman` with `--rm --network=none`, a throwaway initdb, and the fixture of doc §6 plus the extra roles named below. The probes and their outputs are `~/.cache/nv3-review/gate-C-2-SPEC/pg/g1.sql`–`g3.sql` and `.out`. `SELECT version()` printed `PostgreSQL 17.11 (Debian 17.11-1.pgdg13+2)`. Afterwards no container named `nv3-gate-c2spec*` remained.

**The doc's claims, re-run (all agree with the doc):**
- §5.2's pairs: as `r1`: t, pt b/*, INSERT pt(a), f1, pv, ps.x, and EXECUTE pp and EXPLAIN after the REVOKE; as `r4`, FOR UPDATE and FOR KEY SHARE run; as `r2` with `search_path = s2, public`, `SELECT * FROM t` gives public.t's columns.
- §3.4's `pg_cast` table. This gate re-extracted it and it matches row for row, `i`/`a`/`e` and `b` included.
- §3.1's OIDs, array OIDs, categories and preferred flags.
- §3.5: `1 + 1.5` numeric; `1 + '1'` integer; `round(1)` double precision; `1.5::float4 + 1` double precision; `'a' || 'b'` text; `nullif(1, 2.5)` numeric; `now() - '1 day'` gives 22007; `'1' + '1'` and `-'1'` give 42725 with the doc's HINT; `ff(1)` gives 42725; `count(a)` bigint.
- EXPLAIN VERBOSE shows `text((b = 'x'::text)), float8(a), (a)::text, 5`.
- §3.6: `'a'::varchar UNION 'b'::text` varchar; the CASE with an ELSE of text gives text; `coalesce(1::int2, 1::int4, 1.5)` numeric.
- §3.7: `JOIN … ON 1` gives 42804 `argument of JOIN/ON must be type boolean, not type integer`, and `LIMIT 1.5` runs.

**Four of §8's "not observed" points, now observed:**
- **The operator's and the cast's functions are checked.** After `REVOKE EXECUTE ON FUNCTION int4pl(int4,int4)` and `int8(int4)` FROM PUBLIC, as `r1`: `SELECT a + 1 FROM pt`, `SELECT 1 + 1` and `SELECT a FROM pt WHERE a + 1 > 0` each give 42501 `permission denied for function int4pl`, and `SELECT a::int8 FROM pt` gives `… function int8`.
- **A prepared statement is re-bound when the effective path changes.** `PREPARE q4 AS SELECT * FROM t2`, then `SET search_path = s2, public`, then `EXECUTE q4` returns s2.t2's row. When the re-bind changes the output columns, `EXECUTE q3` (`SELECT * FROM t`) fails with 0A000 `cached plan must not change result type` (C-2-SPEC-F1).
- **`$user`.** A statement prepared as `postgres` and executed as `r2`, which owns schema `r2`, is re-bound to `r2.t2`.
- **The 42804 construct words**: `CASE types boolean and integer` (the ELSE first, which confirms §3.6's order), `COALESCE`, `GREATEST`, `LEAST`, `VALUES`, `ARRAY` and `INTERSECT types integer and boolean cannot be matched`.

**Checks PG17 makes that the doc leaves out** (the source of RW-1 to RW-5):
- **USING and NATURAL** (role `r5`: SELECT on t, SELECT (d) on u). `SELECT d FROM t JOIN u USING (a)` and `SELECT d FROM t NATURAL JOIN u` each give `permission denied for table u`. `SELECT d FROM t JOIN u ON true` runs.
- **The ON CONFLICT arbiter.** As `r6` (INSERT on t only), `INSERT INTO t VALUES (1) ON CONFLICT (a) DO NOTHING` gives `permission denied for table t`, while `… ON CONFLICT DO NOTHING` and a plain INSERT run. As `r13` (INSERT, UPDATE (b)), `… ON CONFLICT (a) DO UPDATE SET b = 'z'` is denied. As `r11` (INSERT, UPDATE (b), SELECT (a)), the same statement runs, and so does `… (a) DO NOTHING`.
- **DO UPDATE reads.** As `r7` (INSERT, UPDATE (b), SELECT (a)), `… DO UPDATE SET b = excluded.b` is denied. As `r12` (SELECT (a, b)), `SET b = excluded.b` runs, while `SET b = excluded.c::text`, `… WHERE excluded.c > 0` and `… WHERE t.c > 0` are each denied. As `r8` (INSERT, SELECT, no UPDATE), DO UPDATE is denied.
- **INSERT's target list.** As `r10` (UPDATE (a), INSERT (a) on t), `INSERT INTO t(a, b) VALUES (9, DEFAULT)` is denied, while `INSERT INTO t DEFAULT VALUES` runs. `UPDATE t SET a = 1` passes the check (it then hits 23505), while `UPDATE t SET a = 1 WHERE c = 0` and `UPDATE t SET a = c` are denied, and so are `INSERT INTO t(a) SELECT a FROM u` (for u) and `DELETE FROM t`.
- **The current role, not the binder's.** `PREPARE pq AS SELECT * FROM t` as `postgres`, then `SET ROLE r1`, `EXECUTE pq` and `EXPLAIN EXECUTE pq` each give `permission denied for table t`.
- **Schema USAGE after a REVOKE.** As `r9`, which has USAGE on ps, `PREPARE q AS SELECT * FROM ps.x` runs. After `REVOKE USAGE ON SCHEMA ps FROM r9`, `EXECUTE q` gives 42501 `permission denied for schema ps`, because PG17 re-analyses after the namespace change. A statement prepared as `postgres` and executed as `r1` (no USAGE on ps) runs, and so does the doc's reading of that case.

## Findings (REWORK: each is a defect)

**Privilege part (§5, tier R):**
- **RW-1. USING and NATURAL columns are not in §5.1's record.** §5.1 lists where a read column comes from ("the select list, WHERE, ON, GROUP BY, …"), and the list has no entry for a USING or NATURAL join's implied condition. PG17 requires SELECT on each input's copy of the common columns (observed above). Under the doc's text, a role with SELECT on t and on u (d) alone would run `SELECT d FROM t JOIN u USING (a)`, and so learn which rows of t have a match in u.a, a column it cannot read. *Fix:* §5.1 records the common columns of both inputs. Add that pair to §5.2 or §6, with a mutant (PRIV-USING-UNRECORDED) on `t_priv_record`'s row.
- **RW-2. ON CONFLICT is not in the record.** §5.1 says nothing about it. PG17 records three things (observed):
  - SELECT on the conflict target's columns, for DO NOTHING as well as DO UPDATE (it is the existence probe);
  - SELECT on every column that DO UPDATE's SET or WHERE reads, through the target or through `excluded`;
  - UPDATE on the columns SET assigns.

  Under the doc's text, a role with INSERT alone runs `INSERT … ON CONFLICT (a) DO NOTHING`, and the row count tells it whether a key exists. *Fix:* state the three rules. Add the `r6`, `r7` or `r12`, and `r13` pairs, with mutants PRIV-ARBITER-UNRECORDED and PRIV-EXCLUDED-UNRECORDED.
- **RW-3. "The columns inserted" is undefined for DEFAULT.** PG17 records every column of INSERT's target list, whether written or the first n, including one whose value is DEFAULT. DEFAULT VALUES gives an empty set (observed). The doc's wording admits leaving a DEFAULT-valued column out, which is a missed check. *Fix:* define the set, and add the `r10` pair.
- **RW-4. §5's tests miss three ways the check can go wrong.** Each fails no pair in the doc:
  - **PRIV-BIND-ROLE:** the check runs at every execution, but against the role that bound the statement. Every §5.2 pair binds and executes as one role, and PRIV-AT-BIND-ONLY is caught only because the REVOKE changes that same role's grants. A statement prepared by a superuser and executed after `SET ROLE` would run. *Pair:* PREPARE as `postgres`, `SET ROLE r1`, EXECUTE → 42501 (observed). Its forms belong to C-5, and to C-6 for a cached plan.
  - **PRIV-WHERE-UNRECORDED:** UPDATE's SET and WHERE reads, and DELETE's WHERE reads, are not recorded. No pair reads a column in an UPDATE or a DELETE that the role may modify but not read. *Pair:* the `r10` pairs above.
  - **PRIV-OPFUNC-UNRECORDED:** an operator's function, or a cast's, gets no EXECUTE check. The only function pair is a direct call, `f1()`. *Pair:* the `int4pl` and `int8` REVOKE pairs above, which are now observed.

  §7.7.2 gates this part at R. It needs a pair that fails on each clause of §5.1 and §5.2, and today it has none for these three.
- **RW-5. Two gaps a later card would turn into holes.**
  - **(a) Views.** §1.2 admits relation kind *view*, and §5.2 checks the view itself (observed `permission denied for view pv`). Nothing says who expands a view, or against which role its base relations are checked. PG17 checks them as the view's owner, or as the invoker under `security_invoker`. C-3 builds its IR from the bound statement, and a view's base relations that reach it unchecked would be readable by anyone allowed to create a view. *Fix:* either specify expansion and the base-relation check in §5, or put views outside the slice (0A000) until a spec card does so before D-10e.
  - **(b) Schema USAGE after a REVOKE.** §5.3 checks USAGE only at binding. A reuse is invalidated only by the catalog version (§3.6) or the effective path (§2.3). PG17 re-analyses after a REVOKE of USAGE on a schema the statement names, and then fails (observed). *Fix:* §5.3 states that a GRANT or REVOKE on a schema changes the catalog version that a bound statement records, or that reuse rechecks `usage` for each named schema. Add the `r9` pair (C-6 and D-11a forms).

**Other parts (F):**
- **RW-6. CAST-STEP-FIRST is equivalent on its pair.** PG17's step 3 (`func_get_detail`) treats a one-argument call as a cast only for an unknown literal, or when `find_coercion_pathway` gives RELABELTYPE or COERCEVIAIO. bool → text and int4 → float8 have `pg_cast` function rows (§3.4), so they give FUNC. `text(b = 'x')` and `float8(a)` are therefore function calls whichever of steps 2 and 3 runs first, and the mutant does not fail its pair. The quoted manual sentence ("could be converted … by applying that type's I/O functions") is looser than the code. An implementer following it literally would bind `text(b = 'x')` as a cast node. *Fix:* state step 3's condition as the code does: an unknown literal, a binary-coercible type, or an I/O conversion with no `pg_cast` row. Rename the mutant to what the pair does catch, e.g. LOOSE-CAST-STEP, "step 3 takes any explicitly castable argument". If a step-order mutant is kept, give it a distinguishing pair or record it as equivalent.
- **RW-7. `count(a)` cannot be resolved under the doc's own rules, and §3.5's out-of-slice rule contradicts O-3.**
  - **(a)** PG17's only one-argument `count` is `count("any")` (observed in `pg_proc`). §6's fixture keeps only rows "whose argument types are all in §3.1", and §3.1 has no `"any"`. §3.5 has no rule for an `"any"` parameter either. So §3.5's pair `SELECT avg(a), sum(a), sum(c), count(a), max(b) FROM t` → …, int8, … fails with 42883 in the double. `SELECT count(count(*)) FROM t` likewise depends on the order of resolution and nesting. *Fix:* admit `"any"` parameters, with PG17's rule: any argument is accepted with no coercion, an unknown argument stays unknown, there is no exact match, and the type is not preferred. Then add `count("any")` to the fixture's rows.
  - **(b)** §3.5 says that a call collecting a polymorphic, variadic or defaulted candidate fails with 0A000. O-3 and D-6 say `'1' || 2` fails with 42883. That is true only if such candidates are never collected: PG17's `||` includes `text || anynonarray`. Its `=` includes `anyarray = anyarray`, and `max` includes `max(anyarray)` and `max(anyenum)`. Under §3.5 as written, a catalog or registry holding PG17's rows, as the adapter card's full form would, makes every `=`, every `||` and `max(b)` fail with 0A000. *Fix:* say which it is. Either such candidates are dropped at collection, which matches the fixture rule, O-3 and `'a' || 'b'` → text, with a sentence on why dropping never yields a resolution other than PG17's, or the registry holds none. Make the pairs agree with the choice.

## Rulings asked for

- **E-1: a refinement, not a conflict.** PLAN-v3 §3.6's "keyed on (statement, catalog version, parameter types)" names the lookup key. It does not say that a hit is reused whatever the session, and PG17's own plan cache revalidates a hit against the search path. This gate observed that (q4 re-bound to s2.t2, and `$user` re-bound to r2.t2). Reusing a hit across effective paths would bind names the current session cannot see, or, through a lost USAGE, may not see. So the doc's rule is required, and it is consistent with the plan. **Plan text:** adopt the card's P-5 at the next plan card, with one sharpening: "and reused only under the effective search path its statement was bound with (which depends on the current role through `$user` and schema USAGE; C-2 spec §2.3)". Whether that is a key component or a reuse check is C-6's choice. Note for D-11b: once RLS exists, PG17 also re-plans when the role changes for an RLS-dependent plan, so the same §3.6 line will need the role.
- **T-1 (polymorphic, variadic and defaulted functions staged until before C-11):** sound. PG17's polymorphic families deserve their own observed vectors, and the cost is errors, not wrong answers. The staging must be stated consistently (RW-7 (b)), and the pseudo-type `"any"` is needed now (RW-7 (a)).
- **T-2 (the adapter card):** agreed. The plan card should cut it as a named row, with Depends B-4a and C-4b–f (the registry's `input` and candidate rows), as P-1 says.
- **T-3 (RLS):** not a plan conflict for this card. Row C-2's deliverable names no RLS. D-11a/b delivers roles, GRANT and RLS, and builds the rewrite in the binder layer that §3.6 lists. The plan card should reword D-11a/b's Depends cell to say "the RLS rewrite, built by D-11a/b in nucleus-sql's binder layer, on C-2's privilege record". D-11b carries the role-in-reuse rule noted under E-1.
- **T-4 (the parse step on C-2's card):** agreed. It is the binder's input, and no other row is a better owner. Pin the `sqlparser` version on C-2's card, and record the AST forms that §4 rejects.
- **T-5 (one `not supported yet: ` prefix for our 0A000 messages):** fine.
- **T-6 (§8's unobserved list):** four of its points are now observed (above). The rework should move them into the body with the vectors from this verdict.
- **O-1 (CHAR(n) needs a C-Q3s spec card before C-9):** agreed. It is on C-9's critical path, because NBench OLTP's sysbench and TPC-C schemas use CHAR(n). Until then, failing with 0A000 is honest. P-4 stands.
- **"Full forms only" (D-4):** right. PLAN-v3 §9's legend says "An in-memory double never counts toward a §8 criterion or a spec-named test". §7 gives each test a full-form owner, and the double rows "count toward nothing". See NIT-3 for two gaps in §7's Needs and Form.

## Notes

- NIT-1: GROUP-BY-OUTPUT-FIRST's stated outcome is wrong. Under the mutant, `GROUP BY b` groups by output `b`, which is `t.a`, so `b AS a` (`t.b`) is ungrouped and the statement fails with 42803 naming `"t.b"`. It does not bind. The mutant is still caught, because the pair checks `"t.a"`.
- NIT-2: PG17 gives HINTs that the doc's pairs leave out: `SELECT * FROM t, (SELECT t.a) s` adds HINT `To reference that table, you must mark this subquery with LATERAL.`, and `SELECT t.a FROM t AS x` gives HINT `Perhaps you meant to reference the table alias "x".` (observed). §6 checks "the … HINT the pair gives". Either give the HINTs, or say that a pair with no HINT checks none.
- NIT-3: in §7, C-5's and C-6's rows do not say whether their form is the double or the full one. D-11a's full form of the `EXECUTE pp` pair also needs C-5's prepared statements, and its Needs cell names only C-2 and B-4a.
- NIT-4: §2.3's effective path leaves out `pg_temp`. That is harmless while the slice has no temporary tables, but worth one clause.

## Follow-ups

- **C-2-SPEC-F1 (C-5's card): a re-bind that changes the output columns.** PG17 re-binds a prepared statement when its effective path changes. If the new binding's output columns differ, EXECUTE fails with 0A000 `cached plan must not change result type` (observed: `PREPARE q3 AS SELECT * FROM t`, then `SET search_path = s2, public`, then `EXECUTE q3`). §2.3's "binds afresh" says nothing about this case. C-5's card, which owns prepared statements, must carry it, and C-6 must carry the cached-plan analogue.
- **C-2-SPEC-F2 (the next plan card): E-1's plan text.** Apply E-1's ruling to PLAN-v3 §3.6 as the sharpened P-5 above, together with the card's P-1 to P-4 as amended by the T-2 and T-3 rulings.
