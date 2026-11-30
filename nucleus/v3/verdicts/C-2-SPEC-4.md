Card: C-2-SPEC-4
Class: spec
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: T3 review sub-agent (Claude session 9dbba337-9fd6-4dfb-8789-9fb5a3ca6d6d) for thread 45584af2-e651-490e-862c-3402320cffa3, the independent confirming P gate (round 4) of spec card C-2-SPEC-4 rework 3 (this agent wrote neither the card, its applications 8dd9d120, cea160a4, 9547c45d or ab2232e3, nor any part of draft 4, and is not the orchestrator)
Date: 2026-11-30
Gate-exit: GATE EXIT=0
Commit: ab2232e3a0d4d64c8d3744ea32bae8594cb2dcf5
Mutants: spec text, none in code; the 5 new closure mutants judged against their pairs as written (all killed: PRIV-CLOSURE-SELF-PAIR-DROPPED by `t JOIN u ON t.c = u.a` with `int8eq` revoked, PRIV-CLOSURE-ONE-WAY by the same with `int48eq` revoked, PRIV-CLOSURE-EQUIV-LINK-DROPPED by X03 `int82eq`, PRIV-CLOSURE-FAMILY-MEMBER-DROPPED by `NOT (i < 1)` `int4ge`, PRIV-CLOSURE-NEGATOR-DROPPED by `NOT (tx LIKE 'a%')` `textnlike`), the 17.11 side of each pair re-observed by this gate (its re-run of `s4h`: X03, X05, X20, X32, X33). The card's 31 planted doc faults re-run (check4.sh, own copy): 31 of 31 caught in both locales, on the lines the card names
Followups: C-2-SPEC-4-F6

## Verdict in brief

**REWORK**, on `ab2232e3a0d4d64c8d3744ea32bae8594cb2dcf5`. The mechanics are exact. Every denial seen in rounds 1–3 is held by the closure, and this gate re-ran the author's whole sweep and evidence rows with identical output. But the closure is limited to calls of btree comparison operators the statement makes, and PG17's planner checks comparison functions it gets from elsewhere. This gate found five shapes, four under **default settings**, where 17.11 denies a function the draft-4 record does not hold. So the record is **weaker than 17.11**, and B22's claim that the closure "holds by construction every function of a btree comparison family that PG17's planner may call for a comparison the statement makes" is false:

- **R1.** A Memoize key from a join clause whose operator is in no btree family (LIKE, `~`, jsonb `@>`) checks the equality of the outer side's type. Round 3's rule recorded this; draft 4 dropped it.
- **R2.** A pattern operator (LIKE, `~`, `^@`) over an indexed text column becomes `>=`/`<` (or `=`) index conditions, which an index or index-only scan checks.
- **R3.** A bare bool qual (`f`, `NOT f`, `f IS TRUE`) over an indexed column becomes `f = true`/`f = false`, which checks `booleq`.
- **R4.** `NOT (x ~<~ y)` runs `text_pattern_ge`. The operator is in `text_pattern_ops`, which is not text's type-row family, and step 4 excludes it because it is a step-1 comparison. This one needs no index: it holds on the fixture's `tv`.
- **R5.** A partial index's predicate proof evaluates a family operator between the predicate's and the query's constants, at plan time, with an EXECUTE check. Its types come from the index, not the statement.

One text defect, R6: §5.2 calls the two bool sweep statements "(both run)", which contradicts the closure.

## Mechanics
- **Card.** `cards/C-2-SPEC-4.local.md`, sha256 `8b0c99f27f4f995d7c3727a159440e6e67e2a01ee36d91585ea0afd62e03ec79`, 38 blocks. It is byte-identical to the author's `rw3/C-2-SPEC-4.local.md`. Its diff against the round-3 card (`C-2-SPEC-4.card.pre-rw3.md`, 311 diff lines) was read: the title, D-1c rewritten as the closure, §1.2's additions (B1–B4), B22's F1 sentence and closure bullet, the §5.2 pairs, the five mutants replacing F3's two, O-8 as one class, the Acceptance phrases and count 88 → 91, the dry run's five new faults, and the Changelog text.
- **Branch.**
  - edd66bf4 reverts 9547c45d. `git show edd66bf4:nucleus/v3/docs/C-2-binder.md` is draft 3 byte for byte (sha256 `16dfcbc3…c96b`, the same as the scaffold's).
  - ab2232e3 applies the card. Its doc has sha256 `0eddd48de4e1e14e613433326ec81162e847438d7d76a33380550b8d84415797`, byte-identical to `rw3/draft4.expected.md`.
  - The doc's diff against 9547c45d has exactly the rework-3 hunks: the Status line, §1.2's three rows and paragraph, B22's subquery sentence and closure bullet, the §5.2 pairs, the §6 fixture sentence, the five mutants, O-8, and the Changelog.
- **Scaffold and trial merge.** The scaffold is `17c8758cfdac2f1a09ddd67223b31af0ca370dec` and the merge base f8ae9660. The scaffold's 13 commits since then touch no file of this card. `git merge-tree --write-tree nucleus/v3-scaffold ab2232e3` exits 0 with no conflict (tree `41672e5d…`).
- **Scope.** `git diff --stat nucleus/v3-scaffold...ab2232e3` shows `nucleus/v3/docs/C-2-binder.md` and this verdict file. Both are allowed, and no protected path is touched.
- **Acceptance lines 1–9.** Run with the card's runner (`runacc.py`, sha256 `fe43b993…73c36`, the one round 3 checked) on a fresh `--no-local` clone at ab2232e3, with `nucleus/v3-scaffold` at 17c8758c. All 9 pass in the default locale and under `LC_ALL=C`, the card validates (`validate=None`, one Touch only path, 10 Acceptance commands), and the clone stays clean. Line 10 is the fresh-gate below.
- **Interim Acceptance rule (TOOL-LISTLINE-1-F2).** No line takes `cargo test`'s stdout, and line 10 runs `gate.sh` plainly, so no line is weak.
- **Dry run.** This gate re-ran `check4.sh` (sha256 `c7f90325…abf02`) from its own copy (`gate-C-2-SPEC-4-c4/dry4/`); the author's `dry/` is untouched.
  - The revert gives draft 3. The applied blocks equal `draft4.expected.md`, and the clean pass is ok in both locales.
  - **31 of 31 planted faults are caught**, each in both locales and on the lines the card names; the stray file fails line 9 in both.
  - The reverse gives draft 3 byte for byte (sha256 `16dfcbc3…c96b`; this gate's copy lacked `base3.md` at first, so it compared by hand). The scaffold's doc with the blocks applied gives the same bytes, and the numstat is `82 32`.

## Fresh-gate
- **Command.** The scaffold's `fresh-gate.sh` was extracted through a `--depth 1 --no-local` clone, with `GIT_NO_REPLACE_OBJECTS=1`, `GIT_GRAFT_FILE=/dev/null` and hooks off for the clone. There was no `EXTRACT FAILED`, and the clone printed scaffold id `17c8758cfdac2f1a09ddd67223b31af0ca370dec`.
  - `fresh-gate.sh` has sha256 `40a5b232a5ac2c0cd1629ab6f7aa24396e1a6379d36db536a96a84ba35404899`.
  - `git-env.sh` has sha256 `8a784782b42b094ff82e5ad1b497feadab49e2a2f05328d765ae5eca0b073977`.
- **The run.** It was prefixed `systemd-run --user --scope --quiet -p CPUWeight=10000 --`, with `CARGO_TARGET_DIR=$HOME/.cache/nv3-target/gate-C-2-SPEC-4`. It ran as a background task, which this gate waited for, with stdout and stderr going to files. Its lines, verbatim:
```
fresh-gate: commit ab2232e3a0d4d64c8d3744ea32bae8594cb2dcf5
fresh-gate: base 17c8758cfdac2f1a09ddd67223b31af0ca370dec
fresh-gate: checks passed (5160 files hashed in 4.02 s)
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
- **How they ran.** Each file ran through `nucleus/v3/bench/nbench/bin/nb-podman run --rm --network=none --user postgres -v <dir>:/work:ro,Z`, on image `docker.io/library/postgres@sha256:2d2b8998d31037bf721cfdf764d76ba74171b4fab3431b7f72c27c56ddbdf9e3`, whose `version()` is `PostgreSQL 17.11 (Debian 17.11-1.pgdg13+2)`, database collation `en_US.utf8`. One container at a time, each removed after its run (`podman ps -a` shows only an unrelated container, eight months old), with `CARGO_BUILD_JOBS=2`. The runner is C-2f's `run.sh` (`13d6d0a9…efe3b`). Statements run as `r2`.
- **Files,** in `~/.cache/nv3-review/gate-C-2-SPEC-4-c4/pg/` (stderr empty for each):

  | Probe | .sql | .out |
  |---|---|---|
  | s4h0 (the author's, re-run) | `7f3a692c…e781b` | `8a7fb2e0…45712` |
  | s4h (the author's, re-run) | `18ac95ab…d71d2` | `00426116…4c080` |
  | g14 | `21207a7b…f3bec` | `4102c8f7…96728` |
  | g15 | `1a41dab6…7581f` | `9dfde739…2cb7c` |
  | g16 | `b7b5367d…f5798` | `65da46e0…541fe` |

  In g14 one `\echo` heading (line 71) holds an apostrophe and is cut; its EXPLAINs and statements ran, and no outcome is affected.

**Never weaker, for every denial seen so far: confirmed.**
- **The re-run.** The author's `s4h0` and `s4h` were re-run unchanged. Their outputs equal the author's line for line (LOCATION lines aside).
- **The sweep.** Of SW001–SW186, over 31 pairs, 184 are denied exactly the function revoked. SW027 and SW030, bool's `NOT (x <> k)` and `NOT (x = k)`, run, as the card says.
- **Each listed denial against the closure.** This gate traced each one through B22's steps:
  - D01–D06, H02, H04 and M11 are `int8eq`, (int8, int8), from step 1's (L, L) or (R, R) of an (int8, int4) or (int4, int8) pair.
  - M22 and M23 are `int4eq`, (int4, int4), from `int4 = int8` and `int4 < int4`.
  - BM1 is `int48eq`, step 1's (R, L) of `mx.c = my.a`.
  - X01 and X05 are `int4eq` and `int4ge`, members of (int4, int4); X10–X12 are `int4ne`, the `=` negator; X13 is `int84ge`.
  - X03 and X31 are `int82eq`, step 2's link int8 = int4 = int2.
  - X20–X23 are the LIKE, ILIKE and `~` negators, from step 4.
  - SWV1 and SWV2 are `textne` and `text_ge`, from (text, text) through varchar's relabel.
- **Moved controls.** The seven controls moved to the stricter list are `c = 1`, `c > ANY`, `c <> ALL`, `c = ALL`, EXISTS with OR and the uncorrelated EXISTS, each with `int4eq` revoked, and `i NOT IN (1, …, 8)`. Each compares an int4 pair or an (int8, int4) pair, so the closure records `int4eq`. Each runs on 17.11 (`s4c` S30–S38; `s4h` X02 for `<>`). Moving them is right.
- **The remaining "runs" pairs of §5.2.** This gate read each one with a revoked comparison function. None compares a pair whose family function it revokes, but for R6 below:
  - `HAVING count(*) > 0` with `texteq` revoked;
  - `SELECT n IN (SELECT i FROM tv) FROM tv` with `int4eq` revoked (`numeric = numeric`);
  - `corr(DISTINCT i, i)` and `corr(DISTINCT n, n)`;
  - T-7's hash controls.
- **O-8's representatives.** Each runs on 17.11: `i = 1` with `int4lt` revoked (X30), `i < 1` with `int4ge` (X06), `i <> 1` with `int4eq` (X02), `t.c = u.a` with `int8eq` or `int48eq` (X32, X33), `t.a < u.a` with `int4eq` (round 3's F64), `c = 1` with `int4eq` (`s4c` S30), and bool's folded comparisons (SW027, SW030). O-8 states the class once, then its pairs. Item 3 is met.

**What 17.11 does not check (g14 P7, g16 H1–H2):**
- A hash join's hash functions (`hashint8`, `hashint4` and their extended forms revoked; plan `Hash Join`) run.
- A merge join's `btint84cmp`, `btint48cmp`, `btint8cmp`, `btint4cmp` and sort support run.
- A hash aggregate's hash functions run (g15 Q3b).
- Memoize's own hash functions run (g15 Q3a, a memoized plan with `hashint8` revoked).
- GREATEST and LEAST with `btint4cmp` revoked run.
- No operator over §3.1's types is hashable or mergeable outside a btree family (g14 P8b, 0 rows).

So T-7's list is the only place a hash function is checked, and the other draft-4 rules need nothing for these.

## Findings

Each finding below is a shape where 17.11 denies a function the record does not hold. Each is a REWORK cause by this round's brief.

**R1 (REWORK): a Memoize key from a join clause whose operator is in no btree family.**
- **What 17.11 does.** `check_memoizable` sets `left_hasheqoperator` and `right_hasheqoperator` for **every** two-argument `OpExpr` join clause, whatever its operator, from `lookup_type_cache(exprType(arg), TYPECACHE_EQ_OPR)`. `paraminfo_get_equal_hashops` takes every clause the parameterized inner path enforces (`ppi_clauses`), its filter clauses included, not only index conditions. `ExecBuildParamSetEqual` checks EXECUTE on each such equality.
- **Observed, default settings** (g14 P4, g15 Q4; `mo (c int8, b text, j jsonb)` of 2,000 rows, `mi (a int4, d text, j jsonb)` of 1,000,000 rows indexed on `a`). The plan is Nested Loop → Memoize, `Cache Key: mo.b, mo.c`, Index Cond `(mi.a = mo.c)`, Filter `(mi.d ~~ mo.b)`. These are denied:
  - `SELECT count(*) FROM mo JOIN mi ON mi.a = mo.c AND mi.d LIKE mo.b`, `permission denied for function texteq` with `texteq` revoked (P4a, Q4a);
  - the same in a WHERE (Q4b);
  - `… AND mi.d ~ mo.b` (P4c);
  - `… AND mi.j @> mo.j`, denied `jsonb_eq` with `jsonb_eq` revoked (P4e).

  With `enable_memoize` off the same statement runs (P4d). The EXISTS form is not memoized and runs (P4b).
- **The record.** It holds `int48eq`, the integer family's members over int4 and int8, `textlike` and `textnlike`, but no `texteq`; for P4e it holds `jsonb_contains` and no `jsonb_eq`.
- **The regression.** Round 3's rule ("each AND-term … that calls an operator of two arguments, each referring to a column") recorded the equality of each argument's type for these, whatever the operator. Draft 4 limits step 1 to btree members, so this regresses.
- **The fix,** for example: for every call of an operator of two arguments, anywhere in the statement, record the equality function (§1.2) of each argument's type after its coercion to the operator's input type (the type `exprType` gives: text for a varchar relabelled, the array type for anyarray). This is round 3's rule widened to any position, which the closure already does for comparisons. Put the calls PG17 never memoizes into O-8's class, and add a pair and a mutant (for example `mo JOIN mi ON mi.a = mo.c AND mi.d LIKE mo.b` over large tables).

**R2 (REWORK): index conditions that a pattern operator becomes.**
- **What 17.11 does.** For `~~`, `~~*`, `~`, `~*` and `^@` with a constant pattern of fixed prefix, the operator's support function (`textlike_support` and the others) gives the index lossy conditions `>=` and `<` of the index's btree family, or `=` for a pattern with no wildcard. `create_indexscan_plan` puts these derived clauses in `indexqualorig`, or `recheckqual` for an index-only scan. `ExecInitIndexScan` and `ExecInitIndexOnlyScan` initialize them with `ExecInitQual`, which checks EXECUTE, even if no row is rechecked. A bitmap index scan does not initialize them: P1a–P1c ran under a bitmap plan.
- **Observed, default settings** (g15 Q1; `lc (s text COLLATE "C")`, a plain btree index, 100,000 md5 rows). The plan is Index Only Scan with `Index Cond: ((lc.s >= 'abcd'::text) AND (lc.s < 'abce'::text))`. With `text_ge` revoked these are denied `text_ge`:
  - `SELECT s FROM lc WHERE s LIKE 'abcd%'` (Q1a, Q1b);
  - `… WHERE s ~ '^abcd'` (Q1c);
  - `… WHERE s ^@ 'abcd'` (Q1d).

  With `texteq` revoked, `… WHERE s LIKE 'abcd'` is denied `texteq` (Q1e). Under the default collation, an index `(s text_pattern_ops)` gives `~>=~` and `~<~`: `SELECT count(*) FROM lp WHERE s LIKE 'abc%'` (an index-only scan) is denied `text_pattern_ge` (g14 P2a). With index and bitmap scans off, the LIKE runs (P1f).
- **The record.** It holds `textlike` (or `textregexeq`, `starts_with`) and step 4's negator. It holds no `text_ge`, `text_lt`, `texteq` or pattern-family member.
- **Why it matters here.** C-Q3s defines only C collation (§8 O-2), so the C case (Q1) is the one Nucleus's catalog will present.
- **The fix,** for example: a call of a pattern operator gives the pair (L, L) of its left input type (text, or bytea for bytea's LIKE) to step 1, with the members of every btree family over that pair (text_ops and text_pattern_ops). Add a pair and a mutant.

**R3 (REWORK): a boolean qual over an indexed column becomes `= true` or `= false`.**
- **What 17.11 does.** `match_boolean_index_clause` turns a qual that is a bool index key, its NOT, or `IS TRUE`/`IS FALSE` over it into the index condition `key = true` or `key = false`. That condition is initialized as above and checks `booleq`. From the sources, not probed: an index on a bool expression (`CREATE INDEX ON t ((i > 5))`) matches a qual written as that expression too.
- **Observed, default settings** (g14 P3, g15 Q2; `fb (f bool, x int4)`, 100,000 rows, btree on `f`, the matched value rare). With `booleq` revoked these are denied `booleq`:
  - `SELECT count(*) FROM fb WHERE f` (Index Only Scan, `Index Cond: (fb.f = true)`);
  - `… WHERE f IS TRUE`;
  - `… WHERE f AND x > 0`;
  - `… WHERE NOT f` (`Index Cond: (f = false)`).

  With index and bitmap scans off, `WHERE f` runs (P3d).
- **The record.** These statements call no operator, so the closure is empty and `booleq` is not held.
- **The fix,** for example: a bool-valued expression standing as a qual, or under NOT or a BooleanTest, gives the pair (bool, bool). Or, more simply and more strictly, any bool expression in a WHERE, ON or HAVING does. Add a pair and a mutant.

**R4 (REWORK): NOT over a member of a btree family that is not the type row's (text_pattern_ops).**
- **What 17.11 does.** `negate_clause` replaces `NOT (x ~<~ y)` with `x ~>=~ y` and checks `text_pattern_ge`.
- **Observed, default settings, the fixture's `tv`, no index** (g14 P5). With `text_pattern_ge` revoked these are denied `text_pattern_ge`, and the EXPLAIN is denied too:
  - `SELECT 1 FROM tv WHERE NOT (tx ~<~ 'a')` (P5a);
  - `SELECT 1 FROM tv WHERE NOT (v ~<~ tx)` (P5b).

  `tx ~<~ 'a'` runs (P5c).
- **The record.** Step 1 takes `~<~`, a member of `text_pattern_ops` of strategy 1, as a comparison giving (text, text). Step 3 records the members of the family "that X's and Y's type rows share", which is `text_ops`. Step 4 covers only "every **other** operator call with a negator", and `~<~` is a step-1 comparison. So `text_pattern_ge` is not recorded.
- **The card's claims.** The catalog (g14 P8) shows `text_pattern_ops` is the only btree family over §3.1's types besides the twelve default ones; its members are `~<~`, `~<=~`, `=`, `~>=~` and `~>~`, with negators `text_pattern_ge`, `text_pattern_gt`, `textne`, `text_pattern_lt` and `text_pattern_le`. So D-1c's "Reach … No family member falls outside it" and the sweep's scope (the twelve families only) miss it.
- **The fix,** for example: step 3 also records, for each comparison, the members over (X, Y) of every btree family its operator is a member of (the operator row gives them). Or step 4 drops "other" and covers every operator call with a negator. Add a pair (P5a) and a mutant.

**R5 (REWORK, or a ruling): a partial index's predicate proof.**
- **What 17.11 does.** For each partial index of a relation, `check_index_predicates` tries to prove the predicate from the query's restrictions (`predicate_implied_by`). `operator_predicate_proof` builds a test of a btree family member between the predicate's constant and the clause's constant (`get_btree_test_op`) and runs it through `ExecInitExpr`, which checks EXECUTE, at plan time, whether or not the index is chosen.
- **Observed, default settings** (g14 P6; `pi (i int4)` with `CREATE INDEX … ON pi (i) WHERE i < 10::int8`, 100,000 rows). With every int8 and int4/int8 comparison function revoked:
  - `SELECT count(*) FROM pi WHERE i < 5` is denied `int84ge`;
  - `… WHERE i = 5` is denied `int84gt`;
  - `… WHERE i > 50000` runs, as there is no proof to try.
- **The record.** It holds (int4, int4)'s members. The (int8, int4) pair comes from the index, which the statement does not name, so no closure over the statement's comparisons can reach it.
- **The fix** needs a ruling, for example:
  - record, for each relation the statement reads, the comparison closure of its partial indexes' predicates together with the statement's comparisons on the same columns (the catalog trait would need the predicates);
  - or state that the catalog C-2 targets has no partial indexes (if B-4a never has them) and make B-4a's card refuse them, so the shape cannot arise.

  Whichever is chosen, D-1c's text should name the case.

**R6 (REWORK, text): §5.2's bool exception is written as "runs".**
- §5.2's closure line ends "but for bool's `=` and `<>`, whose comparison with a constant PG17 folds to the column or its NOT (both run)".
- By §6, a pair whose outcome is "runs" is checked as binding then §5.2's check. The closure records `booleq` and `boolne` for these two statements, so those checks would fail.
- O-8 rightly lists the same two as stricter. §5.2 should say they run on 17.11 and fail here, in the "stricter than PG17, by §8 O-8" bullet, as it does for every other such pair.

**Checked and sound:**
- **§1.2's additions,** item 2:
  - The type row's btree family (`opcfamily` with `opcintype`) matches `s4h0` FAM for all 19 types, varchar through text and the arrays through anyarray.
  - `family_operators` and the operator row's negator and families match `s4h0` MEM. Each is needed: step 1 needs the families, step 3 `family_operators`, and step 4 the negator.
  - The §1.2 paragraph lists the default families and the cross-type groups (integer, float, datetime) correctly.
  - The fix for R4 needs nothing new: the operator row already gives every family.
  - The fix for R1 and R3 needs only §1.2's equality function.
  - The fix for R2 needs the families over text (`text_ops`, `text_pattern_ops`), which `family_operators` already serves if the type row can name more than one, or a pattern operator's row can name them.
- **The five new mutants** are each killed by their pair as written.
- **Earlier rounds,** item 5, are not regressed:
  - Q-1, R1-agg, T-7 (with round 2's R1 and R2) and Q-2 are unchanged in the doc's diff.
  - F1's bullet now defers to the closure, which holds the subquery side's (R, R) `=` for every comparison. Its observations, O-8 entry and mutant stay.
  - The round-2 and round-3 NITs stand.
  - The dry run's 25 older faults and the stray file are still caught.
- **Steps 1–4 as written** hold every shape of rounds 1–3: F3's, R1's rewritten clauses, F4's and F5's.

**NIT:** D-1c's sentence on the sweep's reach should say "the twelve default families" until R4 is fixed.

## Implementation consequences (cards A, B and C-2g, updated for the closure)
- **(A) The implementing C-2 card (tier R, privilege part).**
  - It takes D-1's and D-2's type rows (`input`, `output`, `equality`, `hash`, `btree`), D-1a's subquery rule, D-1b's list rule (T-7) and D-1c's closure as this rework fixes it. Concretely:
    - steps 1–4;
    - R1's per-argument equality for every two-argument operator call;
    - R2's pattern-operator pairs;
    - R3's bool-qual pair;
    - R4's every-family members;
    - R5 as ruled.
  - It needs `OperatorRow.negator`, `OperatorRow.families`, `TypeRow.btree` and `family_operators`.
  - The record's order: the closure's functions after every other, then the grouping equalities, as B22 states.
  - Tests are `t_priv_record` and `t_priv_check`, with the five closure mutants and the new ones for R1–R4.
- **(B) B-4a's adapter card.**
  - It reads `pg_opclass` (the default btree class and its input type), every `pg_amop` btree row over §3.1's types (`text_pattern_ops` included), `pg_operator.oprnegate`, and `pg_amproc` for T-7's hash functions.
  - It records the query it ran.
  - If R5 is ruled by refusal, it refuses partial indexes, or serves their predicates to the trait.
- **(C-2g) The corpus (iii)** gains:
  - joins and correlated subqueries over cross-type, `<`, NOT and rewritten comparisons;
  - joins whose memoized clause is LIKE, `~` or jsonb `@>`;
  - pattern operators and bare bool quals over indexed columns, under C collation, with large analyzed tables so that 17.11 picks Memoize and index or index-only scans;
  - a partial index with a cross-type predicate, if R5 keeps them.

  Its `known.tsv` gains `O8` kinds for the closure's members that a plan does not call, and for the bool fold.
- **The block on `privileges::check` (C-5, C-6)** should wait for this rework, as the record is weaker than 17.11 under default settings in R1–R4.

## Follow-ups
- **C-2-SPEC-4-F6: other plan-time proofs and catalog-made comparisons (spec, security).**
  - R5's mechanism, `predicate_implied_by` → `operator_predicate_proof` → `ExecInitExpr`, is also how PG17 excludes relations by CHECK constraint (`relation_excluded_by_constraints`: under `constraint_exclusion = on` for plain tables, and by default for inheritance children and partitions, all outside §4 today). An expression index can likewise turn a qual that matches its expression into an index condition through the index's opfamily.
  - This gate did not probe these, and none is reachable in §4's slice under default settings beyond R2, R3 and R5.
  - The card that admits partitioning, constraint exclusion or expression indexes should re-run R2's, R3's and R5's probes (g14, g15) against its shapes, and extend the closure or O-8 as needed.
