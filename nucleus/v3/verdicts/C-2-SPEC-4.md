Card: C-2-SPEC-4
Class: spec
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: T3 review sub-agent (Claude session 4450126d-774b-4785-9bd2-d4aaa116fa40, resuming the round-5 gate session 9ace48a7-d67f-4685-907d-d3d4a05dd2f2, which stopped on a usage limit before its fresh-gate run finished) for thread 45584af2-e651-490e-862c-3402320cffa3, the independent confirming P gate (round 5) of spec card C-2-SPEC-4 rework 4 (this agent wrote neither the card, its applications 8dd9d120, cea160a4, 9547c45d, ab2232e3 or ce2a5c8a, nor any part of draft 4, and is not the orchestrator)
Date: 2026-11-30
Gate-exit: GATE EXIT=0
Commit: ce2a5c8a26c2b1d04a4a8d95cd84e2a744476879
Mutants: spec text, none in code; the 9 closure mutants judged against their pairs as written: PRIV-CLOSURE-SELF-PAIR-DROPPED (`t JOIN u ON t.c = u.a`, `int8eq`), PRIV-CLOSURE-ONE-WAY (the same, `int48eq`), PRIV-CLOSURE-EQUIV-LINK-DROPPED (`int82eq`), PRIV-CLOSURE-NEGATOR-DROPPED (`NOT (tx LIKE 'a%')`, `textnlike`), PRIV-CLOSURE-PROC-MISSED (`i = 1`, `hashint4`), PRIV-CLOSURE-BTREE-ONLY (`tx LIKE 'a%'`, `texteq`) and PRIV-CLOSURE-BOOL-QUAL-MISSED (bool subquery qual, `booleq`) killed by their named pairs; PRIV-CLOSURE-FAMILY-MEMBER-DROPPED and PRIV-CLOSURE-FAMILY-MISSED NOT killed by their named pairs (step 4 records `int4ge` and `text_pattern_ge` itself; R4), each killed only by other §5.2 pairs (`i = 1` with `int4lt` or `hashint4`; `tx LIKE 'a%'` with `text_pattern_ge`); 35 card planted faults plus 3 of this gate's caught in both locales; this gate's own 17.11 probe `g19` (below) confirms R4: `NOT (i < 1)` is denied `int4ge` on 17.11 and step 4 records it whatever step 3 does, while `i = 1` with `hashint4` revoked and `tx LIKE 'a%'` with `text_pattern_ge` revoked run on 17.11 (X09), so they kill the two mutants as stricter pairs
Followups: C-2-SPEC-4-F7

## Verdict in brief

**REWORK**, on `ce2a5c8a26c2b1d04a4a8d95cd84e2a744476879`. The mechanics are exact, and the type-family closure holds every denial of rounds 1–4 but R5 (now O-9's). This gate re-ran the author's `s4i` sweep and `s4j`, and its own `g14` and `g15`, on 17.11: all four outputs are byte-identical to the earlier runs, and every denial in `g14`/`g15` is held but P6 (the partial index, O-9). The hunt beyond the closure found GIN on jsonb, BRIN, incremental sort, selectivity functions, planner support functions, JIT and arrays' element functions all clean on 17.11. It found three shapes inside the admitted scope where 17.11 denies and the record holds nothing, and one text defect:

- **R1 (this card's O-9).** Constraint exclusion over UNION ALL members. With the default `constraint_exclusion = partition`, PG17 proves a UNION ALL member's CHECK constraints false from the statement's quals and runs the cross-type btree member it builds for the proof, with an EXECUTE check, exactly as for R5's partial index. O-9 calls constraint exclusion "outside the slice and B-4a's catalog", but §4 admits CHECK expressions in DDL, nothing refuses them, and UNION ALL in FROM is in the slice.
- **R2 (pre-existing, same contract).** A CHECK constraint's, a DEFAULT expression's and a stored generated column's functions at INSERT and UPDATE are checked by 17.11, and the record holds none of them; §1.2's `relation` row gives only "has a default".
- **R3 (pre-existing, same contract).** 17.11 inlines SQL-bodied catalog functions and operators (`int4 + date`, `log(numeric)`, `lpad(text, int4)`, …) and checks the functions of their bodies. The record holds the outer function alone.
- **R4 (text).** PRIV-CLOSURE-FAMILY-MEMBER-DROPPED's and PRIV-CLOSURE-FAMILY-MISSED's named pairs do not falsify them: rework 4's step 4 records every operator call's negator, which is the very function each pair revokes.

R2 and R3 are not new with draft 4, and are not planner-family paths. They meet the brief's rule (17.11 denies, the record holds nothing, inside the admitted scope), so they are listed as REWORK items. The orchestrator may instead rule them into follow-ups (proposed ids C-2-SPEC-4-F8 and F9 below) and keep this card to the closure. R1 and R4 are this card's own and need the rework either way.

## Mechanics
- **Resumption.** The first round-5 session stopped on a usage limit while its fresh-gate run was going (`fg.err`: `Terminated`, the contained `gate.sh` `Killed`); this session reused its complete results (the dry run in `dry5/` and the PG outputs in `pg/`), re-checked each against its files (the `s4i`/`s4j` outputs `cmp`-equal to the author's, `g14`/`g15` `cmp`-equal to round 4's, every `g17`/`g18` line cited below read from the output), ran its own probe `g19` (`pg2/`), and ran the fresh gate anew from a fresh extract.
- **Card.** `cards/C-2-SPEC-4.local.md`, sha256 `a4ddacaf784ee5cae1278725b72cb179981e272c6a54e84560d67882b00d0c15`, 38 blocks, 95 mutants. It is byte-identical to the author's `rw4/C-2-SPEC-4.local.md`. Its diff against the round-4 card (`C-2-SPEC-4.card.pre-rw4.md`) is 350 lines. It has no `## Host smoke` section.
- **Branch.** `card/v3-C-2-SPEC-4` at `ce2a5c8a`: 84acfc3c reverts ab2232e3, then ce2a5c8a applies the card. The doc's sha256 is `a3274b49059843e21e82abdc98e1dc1141bbaf40178224e7fd1e6ef27d68d1a4`, 367 lines, byte-identical (`cmp`) to `rw4/draft4.expected.md`. The worktree is clean.
- **Scaffold and trial merge.** The scaffold is `17c8758cfdac2f1a09ddd67223b31af0ca370dec`, the merge base f8ae9660. `git merge-tree --write-tree nucleus/v3-scaffold ce2a5c8a` exits 0, with no conflict.
- **Scope.** `git diff --stat nucleus/v3-scaffold...ce2a5c8a` shows `nucleus/v3/docs/C-2-binder.md` (133 lines) and this verdict file. Both are allowed, and no protected path is touched.
- **Dry run and Acceptance.** This gate re-ran `check4.sh` from its own copy (`gate-C-2-SPEC-4-c5/dry5/`, the author's `dry/` untouched) with the live card, in a throwaway `--no-local` clone:
  - The revert restores draft 3 (sha256 `16dfcbc3…c96b`). `blocks=38 lines=367`, and the result equals `draft4.expected.md`.
  - The card validates (`validate=None`, one Touch only path, 10 Acceptance commands). **Acceptance lines 1–9 pass in the default locale and under `LC_ALL=C`.**
  - **All 35 planted faults are caught**, each in both locales on the lines the card names; the stray file fails line 9 in both. This gate's own three are caught in both locales too: `type_families` narrowed to btree (line 7), the partial index dropped from §1.2's B-4a sentence (5, 7), and the (T, T) pair dropped from step 3 (5, 7).
  - The reverse gives draft 3 byte for byte, the scaffold's doc with the blocks gives the same bytes, and the numstat is `101 32`.
- **Interim Acceptance rule (TOOL-LISTLINE-1-F2).** No line takes `cargo test`'s stdout, and line 10 runs `gate.sh` plainly, so no line is weak.
- **Fresh gate.** Scaffold `fresh-gate.sh` extracted through a shallow `--no-local` clone (scaffold id `17c8758cfdac2f1a09ddd67223b31af0ca370dec`), run under `systemd-run --user --scope -p CPUWeight=10000` on the full commit id:
  ```
  fresh-gate: commit ce2a5c8a26c2b1d04a4a8d95cd84e2a744476879
  fresh-gate: base 17c8758cfdac2f1a09ddd67223b31af0ca370dec
  fresh-gate: checks passed (5160 files hashed in 2.88 s)
  fresh-gate: 2 file(s) matched through their eol conversion
  GATE EXIT=0
  ```
  Steps: test, clippy, fmt, deny, wasm32, core-paths-selftest, api-surface-selftest and api-surface each `EXIT=0`; enforcement-tests `SKIPPED (no scripts/ or tools/ change)`. Exit 0, stderr empty; `GATE EXIT=0` is the literal last line. (The first session's run of the same command was killed by the usage-limit stop, `fg.err`, and is not a gate result.)

## Never weaker: the re-runs
All PG runs here went through `nucleus/v3/bench/nbench/bin/nb-podman run --rm --network=none --user postgres -v <dir>:/work:ro,Z` on the doc's pinned image (`version()` = `PostgreSQL 17.11 (Debian 17.11-1.pgdg13+2)`), with C-2f's `run.sh` (sha256 `13d6d0a9…efe3b`), one container at a time, each removed after (`podman ps -a` shows only an unrelated container, eight months old). Statements run as `r2`. The files are in `~/.cache/nv3-review/gate-C-2-SPEC-4-c5/pg/`.
- **`s4i` (the whole sweep) and `s4j`, re-run:** both outputs are byte-identical to the author's. `classify_s4i.py` over this gate's `s4i.out`: 244 of 244 members and `=` negators denied for exactly the function; hash procedure 1 denied 17 of 18 (`hash_array` not reached); btree procedures 1–4 and hash procedure 2 not reached. As D-1c says.
- **`g14` and `g15` (round 4's), re-run:** byte-identical to round 4's outputs. Every denial is held by the closure:
  - P1/Q1 `text_ge` (LIKE, `~`, `^@` over a C-collation index) and Q1e `texteq` (LIKE without a wildcard): text from the pattern operator's arguments, `text_ops`;
  - P2a, P5a, P5b `text_pattern_ge`: `text_pattern_ops`;
  - P3a–P3c, Q2a `booleq` (`f`, `f IS TRUE`, `f AND x > 0`, `NOT f`): step 1's bool qual;
  - P4a, P4c, Q4a, Q4b `texteq` and P4e `jsonb_eq` (Memoize on LIKE, `~`, `@>`): the arguments' types, `text_ops` and `jsonb_ops`;
  - P6a `int84ge`, P6b `int84gt` (the partial index): not the closure, O-9's B-4a constraint, as the brief says.
- **The O-8 representatives** (`s4i` O8a–O8e, R4c; `s4j` J04, J10–J12) ran in this gate's re-run, as the doc says.
- **The flipped pairs are right.** T-7's eight-element, `= ALL`, `<> ANY` and cross-type controls with `hashint4`, `hashint8` or `hash_array` revoked now "run on 17.11 and fail here": each compares an int4, int8 or array type (the cross-type ones both), so the closure records that hash procedure 1. R6's bool statements (`NOT (x <> true)` with `booleq`, `NOT (x = true)` with `boolne`) fold on 17.11 (`s4h` SW027, SW030) and are recorded through bool's `bool_ops` members and their negators: stricter pairs, as written.
- **Earlier rounds' rules.** The word diff of the doc against rework 3's application (ab2232e3) removes only the comparison closure's text, §1.2's btree-family column and paragraph, and the operator row's families. The type-family closure is a superset of the comparison closure (any operator's types, not only comparisons'; every ordered pair, not only a call's; every btree and hash family touching a type, not only the default btree one; procedures added). Q-1, R1's aggregate rule, F1, T-7, rework 2's R1 and R2 and Q-2 are unchanged text. Acceptance lines 5 and 6 hold each.

## The hunt beyond the closure (`g17`, `g18`)
`g17.sql` (sha256 `28b703c1…`, output `926652e3…`) and `g18.sql` (`34cd82ac…`, output `c3b0943c…`). `SHOW constraint_exclusion` gives `partition`.

**Clean on 17.11 (each ran with the function revoked):**
- GIN on jsonb, both classes (`jsonb_ops`, `jsonb_path_ops`), every support procedure revoked in turn, `j @> '{"m": 3}'` and `j ? 'm'` under a bitmap scan of the index (G0x). GIN `array_ops` on int4[] with its four procedures, `btint4cmp` or `int4eq` revoked, `ar @> ARRAY[5]` and `ar && ARRAY[5]` (G1x). So the plan's jsonb + GIN (PLAN-v3 §3.8, 2.0) adds no check.
- BRIN `integer_minmax_ops`, each procedure revoked, `i = 5` and `i < 5::int8` (B0x).
- SP-GiST `text_ops`, each of its five procedures revoked, `s < 'abc'` and `s ^@ 'abc'` (S1x); and LIKE and `~` over it under a bitmap scan (S01, S02).
- Incremental sort with a presorted key (`ORDER BY i, tx LIMIT 10`, plan shows `Incremental Sort`, `Presorted Key: i`) with `int4eq` revoked (I01).
- The selectivity estimators `eqsel`, `neqsel`, `scalarltsel`, `likesel` and `eqjoinsel`, and the planner support functions `textlike_support` and `varchar_support`, each revoked, over `=`, `<`, LIKE, a join and a varchar length coercion (E0x). PG17 calls them through `OidFunctionCall`, unchecked.
- JIT forced (`jit_provider` `llvmjit`, every threshold 0): `i4 = 1` with `int4lt` revoked runs, and the control with `int4eq` revoked is denied (J01, J02). JIT adds no check.
- Arrays: with `int4eq`, `btint4cmp`, `hashint4` or `int4lt` revoked, `ar = ARRAY[5, 6]`, `count(DISTINCT ar)`, `GROUP BY ar`, `ar < ARRAY[5]` and a hash join on `ar` all run (A0x): `array_eq` and `hash_array` call the element functions unchecked.
- Row comparisons, window `in_range`, partitions and inheritance are outside the slice (§4 refuses `row constructors` and `window functions`), and the sweep's window shape already showed `in_range` unchecked.
- A bytea LIKE prefix over a btree index (`by LIKE 'AB%'::bytea` → `by >= '\x4142' AND by < '\x4143'`) is denied `byteage` (L01), which the closure holds through `bytea_ops`.

**Denied on 17.11, held by nothing (REWORK):** R1–R3 below. **Denied, outside the plan's access methods:** SP-GiST under an index-only scan (S03), C-2-SPEC-4-F7.

## This gate's own probe (`g19`)
`pg2/g19.sql` (sha256 `23b0da0ba9abde0e…`, output `a29c469546581d94…`), one container on the pinned image (`PostgreSQL 17.11 (Debian 17.11-1.pgdg13+2)`), removed after, as `r2`:
- X01 re-observes R1: UNION ALL over `ca` (`CHECK (i < 10::int8)`), `WHERE i > 20`, `int84le` revoked → `permission denied for function int84le`.
- X02 re-observes R2 at UPDATE: `UPDATE ca SET i = 2`, `int48lt` revoked → `… int48lt`.
- X03, new: a stored generated column is R2's shape too. `gc (i int4, g int4 GENERATED ALWAYS AS (i * 2) STORED)`, `INSERT INTO gc (i) VALUES (3)` with `int4mul` revoked → `… int4mul`.
- X07 re-observes R3: `SELECT count(lpad(tx, 5)) FROM tv` with `lpad(text, int4, text)` revoked → `… lpad`.
- Clean (each ran with the function revoked): unique-index enforcement, ON CONFLICT (a) DO NOTHING and DO UPDATE with `btint4cmp` and then `int4eq` revoked (X04, X05; the only error is the expected `duplicate key value` on the plain duplicate INSERT); `greatest(i, 5)`, `ORDER BY i` and a forced Merge Join (plan shown) with `btint4cmp` and `int4lt` revoked (X06). These agree with §5.1's list of what PG17 never checks.
- X08 and X09: R4 above.

## Findings

**R1. Constraint exclusion over UNION ALL members is inside the admitted scope, and the record does not hold it (§8 O-9, §1.2).**
- **Observed** (`g17` C01, C04; `ca (i int4 CHECK (i < 10::int8))`, `cb (i int4)`; `cd (d date CHECK (d < '2020-01-01'::timestamp))`, `ce (d date)`; default settings; as `r2`; each of the twelve cross-type functions revoked alone):
  - `SELECT count(*) FROM (SELECT i FROM ca UNION ALL SELECT i FROM cb) s WHERE i > 20` → 42501 `permission denied for function int84le`; the other eleven run. EXPLAIN shows `ca` excluded.
  - `SELECT count(*) FROM (SELECT d FROM cd UNION ALL SELECT d FROM ce) s WHERE d > '2020-06-01'::date` → `… timestamp_le_date`.
  - Controls: with `int84lt`/`le`/`ge`/`gt` revoked, the same statement runs under `constraint_exclusion = off` (C02), and `SELECT count(*) FROM ca WHERE i > 20` runs (C03), as a plain relation is no appendrel member. With UNION (not ALL) or with the WHERE inside each arm, it runs (`g18` C06, C07). A same-type CHECK (`cs (i int4 CHECK (i < 10))`) is denied `int4le` (C05), which the closure holds.
- **Why the record misses it.** The statement compares int4 with int4 only, so step 1's set is {int4}. The test operator `int84le` comes from the CHECK's int8 constant, which is no type of the statement. This is R5's mechanism (`predtest.c`, `operator_predicate_proof`), reached through `relation_excluded_by_constraints` for an appendrel member, which PG17 does at its default setting.
- **Why it is inside the scope.** §4 (draft 3, unchanged) says DDL "binds … its CHECK expressions to bool as §3.7 binds WHERE", so B-4a's catalog may hold CHECK constraints. UNION ALL in a FROM subquery and WHERE are §4 forms. §1.2's B-4a sentence refuses partial indexes, partitions and expression indexes only. O-9's "constraint exclusion … outside the slice and B-4a's catalog" is therefore false text: constraint exclusion is no catalog object, and its trigger, a CHECK constraint, is admitted.
- **Fix (either).** (a) §1.2: B-4a's catalog holds no CHECK constraint whose expression compares a column with another type, or none at all, until a card admits them, and §4's DDL sentence says so; or (b) the closure's step 1 adds the argument types of every CHECK constraint of every relation a statement reads (as O-9 plans for partial-index predicates), with `relation`'s row giving them, a §5.2 pair (`C01` above) and a mutant.

**R2. A CHECK constraint's and a DEFAULT expression's functions at INSERT and UPDATE (pre-existing since draft 1; §5.1, §1.2).**
- **Observed** (`g17` K01–K03, `g18` K04; as `r2`, holding INSERT or UPDATE):
  - `INSERT INTO ca VALUES (1)` with `int48lt` revoked → 42501 `… int48lt` (the CHECK `i < 10::int8`);
  - `UPDATE ca SET i = 2` with `int48lt` revoked → `… int48lt`;
  - `INSERT INTO dd (a) VALUES (1)`, `dd (a int4, b timestamptz DEFAULT now(), c int8 DEFAULT (length('abc')))`, with `now()` revoked → `… now`, and with `length(text)` revoked → `… length`.
- **Why the record misses it.** §5.1 records the statement's own calls. PG17 evaluates the CHECK expressions (`ExecConstraints`, `ExecPrepareExpr`) and the defaults the rewriter adds to the target list as executor expressions, checked as the current user. §1.2's `relation` row gives "has a default", not the expression, so the record cannot hold them.
- **Also** (`g19` X03): a stored generated column's expression is evaluated the same way at INSERT and UPDATE (`int4mul` for `i * 2`). §1.2's `relation` row does not say whether a column is generated, so the fix below covers generated columns too, by recording them or by refusing them in B-4a.
- **Fix (either).** §1.2's `relation` row gives each column's default expression and each CHECK expression, and §5.1 records their calls for INSERT (defaults of omitted and DEFAULT-valued columns, every CHECK) and UPDATE (every CHECK; defaults for SET … = DEFAULT); or B-4a's catalog holds only constant defaults and no CHECK constraint until a card does so.
- If the orchestrator rules it out of this card: follow-up **C-2-SPEC-4-F8**, with this text.

**R3. SQL-bodied catalog functions and operators, which PG17 inlines (pre-existing since draft 1; §5.1, §3.5).**
- **Observed** (`g17` F01–F03, `g18` F11–F19; as `r2`; each inner function revoked alone): `SELECT i + d FROM dt` (`int4 + date`, implemented by the SQL function `integer_pl_date`, body `RETURN ($2 + $1)`) → `… date_pli`, and so do `SELECT 1 + '2020-01-01'::date` and `SELECT 1 FROM dt WHERE 1 + d > '2000-01-01'::date`; `log(n)` → `… log` (`log(numeric, numeric)`), `round(n)` → `… round` (`round(numeric, int4)`), `lpad(tx, 5)` → `… lpad` (`lpad(text, int4, text)`), `iv + d` → `… date_pl_interval`, `tm + d` → `… datetime_pl`, `bit_length(tx)` → `… octet_length`, `date_part('year', d)` → `… date_part` (`date_part(text, timestamp)`), `iv + ts` → `… timestamp_pl_interval`. With `integer_pl_date` itself revoked, `i + d` → `… integer_pl_date` (F03), which the record holds.
- **Why the record misses it.** §5.1 records "an operator's implementing function" and the function called. PG17's `inline_function` checks EXECUTE on the outer function and replaces the call by its body, whose calls `ExecInitFunc` checks again. 17.11's `pg_catalog` has 48 such non-set-returning functions (`g17` F's listing); among them over §3.1's types, with no polymorphic, variadic or defaulted parameter: `lpad`/`rpad(text, int4)`, `substring(text, text, text)`, `bit_length(bytea)`/`(text)`, `log`/`log10`/`round`/`trunc(numeric)`, `age(timestamp)`/`(timestamptz)`, `date_part(text, date)`, `timestamptz(date, time)`, the `overlaps` forms over time, timestamp and timestamptz, and the operators `int4 + date`, `time + date`, `interval + date`, `interval + time`, `interval + timestamp` and `interval + timestamptz`. §3.5 collects all of them.
- **Fix (either).** §1.2's `functions` and `operators` rows say whether a function is SQL-bodied and give its body's calls (`pg_proc.prosqlbody`), and §5.1 records them after the outer function, recursively; or §3.5 refuses SQL-bodied functions and operators (0A000) until a card does so.
- If the orchestrator rules it out of this card: follow-up **C-2-SPEC-4-F9**, with this text.

**R4. Two closure mutants name pairs that do not falsify them (§6, B33).** Rework 4's step 4 records the negator of every operator call, family members included.
- PRIV-CLOSURE-FAMILY-MEMBER-DROPPED ("a pair records its `=` member alone"): its pair, `SELECT 1 FROM tv WHERE NOT (i < 1)` with `int4ge` revoked, still fails under the mutant, because step 4 records `<`'s negator, `int4ge` (`s4i` SM124 pairs them).
- PRIV-CLOSURE-FAMILY-MISSED ("only the default btree family"): its pair, `SELECT 1 FROM tv WHERE NOT (tx ~<~ 'a')` with `text_pattern_ge` revoked, still fails under the mutant, because step 4 records `~<~`'s negator, `text_pattern_ge` (SM178).
- Both mutants die on other §5.2 pairs: the first on `SELECT 1 FROM tv WHERE i = 1` failing here with `int4lt` or `hashint4` revoked; the second on `SELECT 1 FROM tv WHERE tx LIKE 'a%'` failing here with `text_pattern_ge` revoked, or `i = 1` with `hashint4`. So the definitions should name those pairs. Rework 3's definitions predate step 4's widening (D-1c: "Rework 3's five stay").

**NIT-1.** §5.1's subquery bullet still says "The comparison closure below holds it" (doc line 238). The closure is now the type-family closure.

## Follow-ups
- **C-2-SPEC-4-F7 (spec, with B-4a's QUEUE follow-up).** §8 O-9 and §1.2's B-4a sentence name what B-4a's catalog holds none of: partial indexes, partitions, expression indexes. They do not name index access methods. PG17's SP-GiST `text_ops` turns `s LIKE 'abc%'` into the index condition `s ^@ 'abc'`, which an index-only scan checks: with `starts_with(text, text)` revoked, `SELECT count(*) FROM ls WHERE s LIKE 'abc%'` → 42501 `… starts_with` (`g18` S03; plan `Index Only Scan using ls_s`, `Index Cond: (ls.s ^@ 'abc'::text)`). `starts_with` is in no btree or hash family, so the closure misses it. PLAN-v3 §3.8 admits only B+tree, HNSW, KV and jsonb + GIN, so this is outside today's scope; GIN on jsonb was clean here (G0x). O-9 should say that B-4a's catalog holds no index of an access method other than btree and GIN on jsonb, and that the card admitting one re-runs `s4i` and this gate's `g17` S and G sections over it. Fold into this card's rework if convenient.
- **C-2-SPEC-4-F8, C-2-SPEC-4-F9:** R2 and R3 above, only if the orchestrator rules them out of this card.

## Implementation plan (after the rework)
- **A (the implementing C-2 card, privilege part, tier R).** §1.2's type rows (`input`, `output`, `equality`, `hash`), `OperatorRow.negator`, `type_families`, `family_operators`, `family_procs`, and the double's rows from `s4i0` TF/TP; §5.1's Q-1, R1 aggregate, F1, T-7 and closure rules with their order; whatever R1–R3 add (CHECK and default expressions in `relation`, SQL bodies in `functions`/`operators`, or the refusals); the 95 mutants, R4's corrected pairs among them, each run on the crate.
- **B (B-4a's adapter card).** Reads `pg_type`, `pg_opclass`, `pg_amop`, `pg_amproc` and `oprnegate`; refuses partial indexes (O-9), and whatever R1–R3 and F7 decide B-4a holds none of (CHECK constraints, non-constant defaults, SQL-bodied functions, other access methods).
- **C-2g.** Its corpus gains cross-type IN/ANY/EXISTS subqueries, two-argument DISTINCT aggregates, a UNION ALL over a CHECK-constrained table and an SQL-bodied operator, and its sweep covers Q-1, Q-2 and the closure once the rows exist; the block on `privileges::check` (C-5, C-6) waits for card A.
