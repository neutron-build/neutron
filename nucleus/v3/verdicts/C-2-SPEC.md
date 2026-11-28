Card: C-2-SPEC
Class: spec
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-5 (medium)
Gate-session: T3 review sub-agent for thread 45584af2-e651-490e-862c-3402320cffa3, the confirming gate after rework 1 (an independent P gate; this agent wrote neither the card, nor its applications a7724a81 and d85b23df, nor the first verdict 5eb8a619, and is not the orchestrator)
Date: 2026-11-28
Gate-exit: GATE EXIT=0
Commit: d85b23df9bd89322b7fee61644e1dd79524cc34c
Mutants: spec text, none in code. The doc's 38 named mutants were judged by reading against their §6 pairs, and the new and privilege ones also against this gate's PG 17.11 re-observation (below): 38 caught. The gate's own: PRIV-USING-LEFT-UNRECORDED UNCAUGHT (C-2-SPEC-F3); PRIV-UPSERT-TARGET-READS-UNRECORDED caught; PRIV-DOUPDATE-WHERE-UNRECORDED caught; PRIV-SET-RHS-UNRECORDED caught; PRIV-DELETE-RETURNING-UNRECORDED caught; PRIV-INSERT-SELECT-SOURCE-UNRECORDED caught; PRIV-EXPLAIN-EXEMPT caught; PRIV-CAST-FUNC-UNRECORDED caught; the step 2/3 swap confirmed equivalent (catalog query below)
Followups: C-2-SPEC-F1, C-2-SPEC-F2, C-2-SPEC-F3, C-2-SPEC-F4

## Verdict in brief

**MERGE-WITH-FOLLOWUPS**, on `d85b23df9bd89322b7fee61644e1dd79524cc34c`. The rework resolves RW-1 to RW-7 and T-6. Every privilege rule the first gate found missing is now in §5.1/§5.2, each with an observed pair and a named mutant that the pair kills. This gate re-observed them on PG 17.11 and every outcome matches the doc. One of the gate's own mutants is uncaught: a binder that records the common columns of a USING or NATURAL join only on the *right* input passes every §5 pair, because the only USING pair (`r5`) can fail only on the right input's side. §5.1's rule text ("on both of its inputs") is correct, so this is a gap in the test plan, not in the spec. A later card can close it with one pair, which this gate observed, so it is follow-up C-2-SPEC-F3 and does not block the merge. Mechanics are clean, and the revert commit's subject is acceptable to the merge tooling (ruled below).

## Gate run

- **Scaffold extract** (GATE-PROMPT step 1): the shallow `--no-local` clone of `nucleus/v3-scaffold` printed **fe8418ffccdb6443263bd98f77b70f266fbffc37**. There was no `EXTRACT FAILED` line.
- **The run:** `systemd-run --user --scope --quiet -p CPUWeight=10000 -- env PATH=$HOME/.cargo/bin:$PATH CARGO_TARGET_DIR=$HOME/.cache/nv3-target/gate-C-2-SPEC bash "$fg/fresh-gate.sh" d85b23df9bd89322b7fee61644e1dd79524cc34c`, run from `~/Workspace/neutron-v3`. Stdout went to `~/.cache/nv3-review/gate2-C-2-SPEC/fg1.out` and stderr to `fg1.err`, separately.
- Its lines, verbatim:
  - `fresh-gate: commit d85b23df9bd89322b7fee61644e1dd79524cc34c`
  - `fresh-gate: base fe8418ffccdb6443263bd98f77b70f266fbffc37`
  - `fresh-gate: checks passed (5016 files hashed in 3.24 s)`
  - `fresh-gate: 2 file(s) matched through their eol conversion`
  - `STEP test EXIT=0`, `STEP clippy EXIT=0`, `STEP fmt EXIT=0`, `STEP deny EXIT=0`, `STEP wasm32 EXIT=0`, `STEP core-paths-selftest EXIT=0`
  - `gate: enforcement-tests runs: the change touches the tooling: nucleus/v3/docs/README.md`, then `test-enforcement: all passed`, `STEP enforcement-tests EXIT=0`
  - `STEP api-surface EXIT=0`
  - the literal last line: `GATE EXIT=0` (process exit 0; `fg1.err` empty apart from the wrapper's `rc=0`; no `not ok` line)
- **Known load rows (FAST-TRACK §3):** none failed, so no re-run of the enforcement step was needed.
- `$fg` was removed afterwards.

## Mechanics

- **History.** The tip is two commits on the first verdict 5eb8a619: 13524d0b (`git revert --no-edit a7724a81`, as the card's Work step 1 prescribes) and d85b23df (the re-application). `git diff --stat nucleus/v3-scaffold...HEAD` lists:
  - `nucleus/v3/docs/C-2-binder.md` (+261);
  - `nucleus/v3/docs/README.md` (+4/−1);
  - the gate-owned `nucleus/v3/verdicts/C-2-SPEC.md`.

  The two doc files are both in Touch only, and nothing protected is touched. 13524d0b leaves both doc files at the scaffold's content.
- **Hashes.** The card's sha256 is c8c90811…295a (395 lines). The doc's is 7eadefb1…5312 (261 lines), and README.md's is 94222656…81f4.
- **Re-application.** This gate re-ran `apply_c2spec.py` on the card into an archive of 13524d0b. It printed `blocks=2 doc_lines=261`, and both outputs are byte-identical to the tip's (`cmp`).
- **Acceptance lines 1–9**, taken from the card and run by `/bin/sh -c` in the worktree: 9 of 9 pass in the default locale, and 9 of 9 under `LC_ALL=C` (`~/.cache/nv3-review/gate2-C-2-SPEC/acc.out`). Line 10 is the fresh-gate run above.

## The revert commit's subject (ruling)

The subject is `Revert "nucleus v3: C-2-SPEC: …"`, git's default. **The merge tooling accepts it.**
- `merge-card.sh` and `enforce-lib.sh` (`check_merge`, `clean_merge`) read no subject of a card-branch commit. They read:
  - the tip's tree, which must be the verdict commit changing only `verdicts/C-2-SPEC.md`;
  - the verdict's fields;
  - the range's changed paths.
- The only subject rule is `audit-merges.sh`. It applies to first-parent commits of the scaffold (`^nucleus v3: merge card/v3-<ID> (`). merge-card creates that merge commit itself, and a card branch's own commits sit behind its second parent.
- The card's own Work step 1 prescribes `git revert --no-edit`, and its "nucleus v3: C-2-SPEC" prefix rule (Work step 4) names the apply commit, which follows it.
- So this is no REWORK item.

## RW-1 to RW-7 and T-6

- **RW-1 resolved:** §5.1 records a USING or NATURAL join's common columns on both inputs, with PRIV-USING-UNRECORDED and the `r5` pairs. See F3 for the mirror pair.
- **RW-2 resolved:** §5.1's ON CONFLICT bullet covers four things:
  - the arbiter's columns, for DO NOTHING and DO UPDATE alike, with no-target DO NOTHING adding nothing;
  - UPDATE on the columns SET assigns;
  - SELECT on the columns SET or WHERE reads, through the target or through `excluded`;
  - mutants PRIV-ARBITER-, PRIV-EXCLUDED- and PRIV-UPSERT-UPDATE-UNRECORDED, with pairs for roles `r6`, `r7`, `r12`, `r13` and `r8`.
- **RW-3 resolved:** INSERT records every target-list column, DEFAULT included, and DEFAULT VALUES records the empty set (PRIV-DEFAULT-COL-UNRECORDED, `r10`).
- **RW-4 resolved:** §5.2 checks against the role current at execution, not the binding role, and adds three mutants:
  - PRIV-BIND-ROLE, with the `pq` pair;
  - PRIV-WHERE-UNRECORDED, with the `r10` and `r14` pairs;
  - PRIV-OPFUNC-UNRECORDED, with the `int4pl` and `int8` pairs.

  §7 gives the execution pairs to C-5 and C-6.
- **RW-5 resolved:**
  - (a) Views and sequences are outside the slice: 0A000 whatever the role (§4). O-5 names the spec card that admits them, due before C-11 or D-10e.
  - (b) §5.3 re-binds when the catalog version is older, with USAGE-NOT-REBOUND and the `r9` pair (ruling T-2 below).
- **RW-6 resolved:** step 3 is stated as `func_get_detail` does it. The mutant is now LOOSE-CAST-STEP, and the `int4($1)` → 42725 pair kills it. The step swap is recorded as equivalent. This gate's catalog query found **zero** one-argument functions named after a §3.1 type, with a §3.1 argument, that are not a `pg_cast` function, so the equivalence holds.
- **RW-7 resolved:**
  - (a) `"any"` is in §3.1 and §3.5, with PG17's rule, ANY-NOT-ADMITTED and `count("any")` among the fixture's rows.
  - (b) Polymorphic, variadic and defaulted candidates are dropped at collection. O-3 records the costs. POLY-NOT-DROPPED is killed by `array_length(ARRAY[1], 1)`, which gives 0A000 in the doc and 42883 under the mutant.
- **T-6 resolved:** §8 lists only `EXCEPT` as unobserved.
- **First verdict's NITs:** NIT-1 to NIT-4 are addressed (GROUP BY's outcome, the HINTs, the §7 forms and Needs, `pg_temp`).

## Observations on PostgreSQL 17.11 (this gate's own)

**Setup.**
- The pinned image `docker.io/library/postgres:17@sha256:2d2b8998…f9e3` ran through nbench's `bin/nb-podman run --rm --network=none`, with a throwaway initdb and the §6 roles.
- The probe is `~/.cache/nv3-review/gate2-C-2-SPEC/pg/h1.sql` and its output is `h1.out`.
- `SELECT version()` printed `PostgreSQL 17.11 (Debian 17.11-1.pgdg13+2)`. Afterwards no `nv3-gate2*` container remained.

**RW-2, ON CONFLICT on `t`.**
- As `r6`: `(a) DO NOTHING` → `permission denied for table t`; no-target `DO NOTHING` runs.
- As `r7`:
  - `(a) DO UPDATE SET b = 'z'` and `(a) DO NOTHING` run.
  - `SET b = excluded.b`, `SET b = t.b || 'y'` and `SET b = 'z' WHERE t.c > 0` → denied.
- As `r12`: `SET b = excluded.b` runs; `SET b = excluded.c::text` and `… WHERE excluded.c > 0` → denied.
- As `r13` and as `r8`: DO UPDATE → denied.

**RW-4, the role current at execution.** `PREPARE pq AS SELECT * FROM t` was bound as `postgres`. Then, after `SET ROLE r1`, both `EXECUTE pq` and `EXPLAIN EXECUTE pq` → `permission denied for table t`.

**RW-4, operator and cast functions.** EXECUTE on `int4pl(int4,int4)` and on `int8(int4)` was revoked from PUBLIC. Then, as `r1`:
- `SELECT a + 1 FROM pt`, `SELECT 1 + 1` and `SELECT a FROM pt WHERE a + 1 > 0` → `permission denied for function int4pl`;
- `SELECT a::int8 FROM pt` → `… function int8`.

**RW-3 and the WHERE reads.**
- As `r10`:
  - `INSERT INTO t VALUES (10)` and `INSERT INTO t DEFAULT VALUES` run.
  - `UPDATE t SET a = 1` passes the check and then hits 23505.
  - `INSERT INTO t VALUES (11, 'x')`, `INSERT INTO t(a, b) VALUES (9, DEFAULT)`, `UPDATE t SET a = 1 WHERE c = 0`, `UPDATE t SET a = c` and `DELETE FROM t` → denied for t.
  - `INSERT INTO t(a) SELECT a FROM u` → denied for u.
- As `r14`: `DELETE FROM t WHERE c = 0` and `DELETE FROM t RETURNING a` → denied. This gate did not re-run the unqualified `DELETE FROM t`.

**RW-7, `"any"`.**
- `pg_proc` has exactly two `count` rows: `count("any")` and `count()`.
- `count(a)`, `count(*)` and `count('x')` are each bigint.
- `'1' || 2` gives text `12`, and `array_length(ARRAY[1], 1)` gives 1. These are O-3's recorded costs.

**Re-binding (§2.3, §5.3).**
- `q4` after `SET search_path = s2, public` returns 200 (s2.t2's row).
- `q5` after `SET ROLE r2` returns 300 (r2.t2's row).
- The `r9` pair: EXECUTE runs before the REVOKE of USAGE and gives `permission denied for schema ps` after it.
- `q2` (bound as postgres, run as r1) runs.

**This gate's own pairs.**
- As `r5`: `SELECT d FROM t JOIN u USING (a)` and `… NATURAL JOIN u` → denied for u; `JOIN u ON true` runs.
- **The mirror**, as `r5m` (SELECT on u, SELECT (b) on t): `SELECT b FROM t JOIN u USING (a)` → `permission denied for table t`, while `SELECT b FROM t JOIN u ON true` runs (F3).
- With `int4lt(int4,int4)` revoked from PUBLIC, as `r1`: `SELECT a FROM pt ORDER BY a` runs, and `SELECT a FROM pt WHERE a < 1` → `permission denied for function int4lt` (NIT-1).

**T-3 probes.** `NULL || NULL`, `NULL = NULL` (boolean), `'a' || NULL` (text), `max(NULL)` (text) and `NULL < NULL` all resolve in PG17. This gate found no slice call where PG17 gives 42725 and the reduced candidate set resolves.

## Rulings asked for

- **T-3 (dropping candidates can turn a PG17 42725 into a resolution): acceptable, with a follow-up.**
  - Why it is bounded: the effect is limited to statements PG17 rejects. §3.5's argument that a kept winner stays the winner is sound. This gate checked it step by step, including each "keep all if none" clause and step e's category choice, and polymorphic parameters never exact-match at c. So no result that PG17 returns can change.
  - What is open: the cases are not enumerated. I-BIND-RESOLVE's "apart from the dropped candidates' recorded cases" is therefore open-ended in that direction.
  - What closes it: the O-3 spec card, due before C-11, must enumerate those cases over the fixture's committed rows, or show that there are none (C-2-SPEC-F4). G3 also flags any accepted-versus-error divergence in its corpus.
- **T-2 (the USAGE re-check depends on D-11a bumping the catalog version and on C-5 and C-6 re-binding): safe to leave to those cards as stated.**
  - Before D-11a there is no GRANT or REVOKE, so no stale-USAGE hole can exist.
  - §5.3 and I-BIND-REUSE state the requirement on C-5 and C-6: re-bind when the recorded version is older.
  - §7 gives USAGE-NOT-REBOUND to D-11a in full form, and D-11a needs C-5 and C-6, so the first real REVOKE is tested end to end.
  - A missing version check in C-5 or C-6 would surface at D-11a's gate as a cross-card fix rather than earlier. That cost is acceptable, and §5.2's per-execution check still guards table and function privileges meanwhile.
  - See NIT-2 for D-11a's form.

## Notes

- NIT-1: §5.1's "every function the statement calls: an operator's implementing function … included" should say *written* operators and casts, including implicit coercions. PG17 does not check the sort or equality operators that ORDER BY, GROUP BY, DISTINCT, set operations or the arbiter index use implicitly. This gate observed it: `ORDER BY a` runs with `int4lt` revoked. A literal reading over-checks, which is safe, but it diverges.
- NIT-2: §7's D-11a row for `t_bind_reuse`'s `r9` pair should name both forms: EXECUTE (C-5) and a reused cached plan (C-6). Its Needs already lists both.
- NIT-3: §5.1's SELECT bullet lists "the target's columns that UPDATE's SET and WHERE … read". UPDATE … FROM's and DELETE … USING's other items are covered by "every column the statement reads", but no pair reads one. This is optional.

## Follow-ups

- **C-2-SPEC-F1 (C-5's card):** carried over from the first verdict, unchanged. A re-bind that changes the output columns fails with 0A000 `cached plan must not change result type`, and C-6 must carry the cached-plan analogue.
- **C-2-SPEC-F2 (the next plan card):** carried over from the first verdict, unchanged. Apply E-1's plan text to PLAN-v3 §3.6, together with P-1 to P-4 as amended by its T-2 and T-3 rulings.
- **C-2-SPEC-F3 (C-2's privilege part; doc §5 at its next draft): the left input's copy of a USING or NATURAL join's common columns.**
  - The gap: the only USING and NATURAL pairs (`r5`: SELECT on all of t, SELECT (d) on u) fail only when the right input's copy goes unrecorded. A binder that records the common columns on the right input alone (PRIV-USING-LEFT-UNRECORDED) passes every §5 pair, yet lets a role with SELECT on u and on t (b) learn which rows of t match u.a.
  - The fix: `t_priv_record` must add the mirror pair, observed here. Role `r5m` holds SELECT on u and SELECT (b) on t. As `r5m`, `SELECT b FROM t JOIN u USING (a)` and `SELECT b FROM t NATURAL JOIN u` → 42501 `permission denied for table t`, while `SELECT b FROM t JOIN u ON true` runs.
  - The NATURAL form was not run here: its common columns are `a` alone, as with USING (a), and it must be observed when the pair is added.
  - The doc's next draft should add the role to §6's fixture and the pair to §5.2.
- **C-2-SPEC-F4 (the O-3 spec card, before C-11): the 42725-to-resolution cases.** Enumerate, over the fixture's committed `pg_operator` and `pg_proc` rows, the calls on which PG17 fails with 42725 and the reduced candidate set resolves, or show that there are none. Record them as I-BIND-RESOLVE's exceptions, or extend §3.5 so that they fail as PG17 does.
