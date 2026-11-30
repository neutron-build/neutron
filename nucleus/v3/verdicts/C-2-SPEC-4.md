Card: C-2-SPEC-4
Class: spec
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: T3 review sub-agent (Claude session 1c81dd23-a8ac-474d-a89d-9ec8674acf45) for thread 45584af2-e651-490e-862c-3402320cffa3, the final, narrow confirming P gate (round 6) of spec card C-2-SPEC-4 rework 5 (this agent wrote neither the card, its applications, nor any part of draft 4, and is not the orchestrator)
Date: 2026-11-30
Gate-exit: GATE EXIT=0
Commit: d0035b33be0315b115598f35f35194261636aa36
Mutants: spec text, none in code; R4's two corrected definitions judged against their pairs as written: PRIV-CLOSURE-FAMILY-MEMBER-DROPPED (`SELECT 1 FROM tv WHERE i = 1`, `hashint4`) and PRIV-CLOSURE-FAMILY-MISSED (`SELECT 1 FROM tv WHERE tx LIKE 'a%'`, `text_pattern_ge`) now killed by their named pairs (neither function is a negator step 4 records); the three new ones, PRIV-CHECK-UNRECORDED (K01, `int84le`), PRIV-DEFAULT-GENERATED-UNRECORDED (K04, `now`) and PRIV-SQL-BODY-UNRECORDED (K08, `lpad`), killed by their pairs, each observed denied on 17.11 (`s4k`); 39 card planted faults plus 3 of this gate's caught in both locales (dry run below)
Followups: C-2-SPEC-4-F10

## Verdict in brief

**MERGE-WITH-FOLLOWUPS**, on `d0035b33be0315b115598f35f35194261636aa36`. Within the bounded scope of this last round (round 5's findings closed as ruled; nothing regressed), every round-5 item is closed:

- **R1** closed. §5.1's new bullet records the calls of the CHECK constraints of every relation the statement reads or writes, and closure step 1 takes its types from "the calls the three bullets above add", so `ca`'s `i < 10::int8` puts int8 in the set beside the statement's int4 and step 3 records `int84le`. K01 is denied `int84le` on 17.11 (`s4k`), and the O-8 cases run (K02 `SELECT count(*) FROM ca` with `int48lt` revoked; round 5's C03 `… FROM ca WHERE i > 20` with `int84le` revoked; both listed under O-8). O-9 no longer calls constraint exclusion out of scope.
- **R2** closed. DML records the target's CHECK (the same bullet, "reads or writes"), the defaults of columns that take theirs, and every stored generated column (K03–K06 observed denied; K05, the column given, runs). K07 `UPDATE gc SET j = 2` runs on 17.11 and is listed under O-8.
- **R3** closed. Every SQL-language function's body calls are recorded, recursively, inlined or not (`function_body`, §1.2). K08 and K10 are denied on 17.11 as written. The rule covers round 5's F01–F03 and F11–F19 by construction: each is a call of a SQL-language function (`integer_pl_date`, `log(numeric)`, `round(numeric)`, `lpad(text, int4)`, `date_pl_interval`'s, `datetime_pl`'s, `bit_length`, `date_part(text, date)`, `timestamp_pl_interval`'s), whose body call the rule records.
- **Catalog and fixture.** §1.2's `relation` gains the CHECK, default and generated expressions and each index's access method (btree or hash); `function_body` gives an SQL function's body calls (`prolang`, `prosqlbody` or `prosrc`). §6 adds `ca`, `cb`, `dd`, `gc` exactly as the probes built them, and `r2`'s INSERT and UPDATE on `ca`, `dd` and `gc`, which every new §5.2 pair needs.
- **F7** closed: O-9 and §1.2 hold btree and hash indexes only, naming GiST, GIN, BRIN and SP-GiST and the SP-GiST `^@`/`starts_with` shape. **R4** closed (above). **NIT-1** closed: "comparison closure" appears only in the changelog's history.

One shape where the record's evidence is weaker than 17.11's behaviour (follow-up F10): a written row's CHECK, default and generated calls are checked by PG17 per row, so the §5.2 pair `UPDATE ca SET i = 2` → `int48lt` holds on 17.11 only when `ca` holds a row, and §6 states no rows. The rule is stricter than PG17 either way, so this is no REWORK.

## Mechanics
- **Card.** `cards/C-2-SPEC-4.local.md`, sha256 `19dda84ef178dad681b0d48c38b6c477d56f18aee04c97a138d4bbeacd6f48fc`, byte-identical (`cmp`) to the author's `rw5/C-2-SPEC-4.local.md`; its diff against the round-5 card (`C-2-SPEC-4.card.pre-rw5.md`) is 222 lines. No `## Host smoke` section.
- **Branch.** `card/v3-C-2-SPEC-4` at `d0035b33`: 1b1e0c48 reverts ce2a5c8a, then d0035b33 applies the card. The doc is 374 lines, sha256 `93ae0a2ccf2da2c8…`, byte-identical (`cmp`) to `rw5/draft4.expected.md`. The worktree is clean.
- **Scaffold and trial merge.** Scaffold `17c8758cfdac2f1a09ddd67223b31af0ca370dec`, merge base `f8ae96608244f1147778f5edb6435e1d107247b5`. `git merge-tree --write-tree nucleus/v3-scaffold d0035b33` exits 0, no conflict.
- **Scope.** `git diff --stat nucleus/v3-scaffold...HEAD` shows `nucleus/v3/docs/C-2-binder.md` (142 lines) and this verdict file only. Both allowed; no protected path.
- **Dry run and Acceptance.** This gate ran its own copy of the author's `check4.sh` (`gate-C-2-SPEC-4-c6/dry6/`, the author's `dry/` untouched) with the live card, in a throwaway `--no-local` clone:
  - the revert restores draft 3; `blocks=38 lines=374`; the result equals `draft4.expected.md`; the card validates (`validate=None`, one Touch only path, 10 Acceptance commands);
  - **Acceptance lines 1–9 pass in the default locale and under `LC_ALL=C`;**
  - **all 39 card planted faults are caught** (38 text faults each in both locales, the stray file on line 9), among them rework 5's `r1-check-gone`, `r2-defaults-gone`, `r3-sql-body-gone` (5, 7, 8) and `f7-access-methods-gone` (5, 7);
  - this gate's own three, each caught in both locales on lines 5 and 7: closure step 1 losing "or among the calls the three bullets above add to it" (R1's `int84le` unheld); the SQL-body rule losing "recursively"; the CHECK bullet narrowed to relations the statement writes (R1's read case);
  - the reverse gives draft 3 byte for byte, the scaffold's doc with the blocks gives the same bytes, numstat `109 33`.
- **Interim Acceptance rule (TOOL-LISTLINE-1-F2).** No Acceptance line takes `cargo test`'s stdout; line 10 runs `gate.sh` plainly. No weak line.
- **Fresh gate.** Scaffold `fresh-gate.sh` extracted through a shallow `--no-local` clone (scaffold id `17c8758cfdac2f1a09ddd67223b31af0ca370dec`), run under `systemd-run --user --scope -p CPUWeight=10000` with `CARGO_BUILD_JOBS=2` on the full commit id:
  ```
fresh-gate: commit d0035b33be0315b115598f35f35194261636aa36
  fresh-gate: base 17c8758cfdac2f1a09ddd67223b31af0ca370dec
  fresh-gate: checks passed (5160 files hashed in 5.84 s)
  fresh-gate: 2 file(s) matched through their eol conversion
  GATE EXIT=0
  ```
  Steps: test, clippy, fmt, deny, wasm32, core-paths-selftest, api-surface-selftest and api-surface each `EXIT=0`; enforcement-tests `SKIPPED (no scripts/ or tools/ change)`. Exit 0, stderr empty; `GATE EXIT=0` is the literal last line.

## Probes
Re-ran nothing of the author's: `rw5/pg/s4k.out` (17.11, `PostgreSQL 17.11 (Debian 17.11-1.pgdg13+2)`) was read line by line against every new claim and agrees with each (K01 `int84le`, K02 runs, K03 `int48lt`, K04 `now`, K05 runs, K06 `int4mul`, K07 `UPDATE 1`, K08 `lpad`, K09 runs, K10 `date_pli`). Its K11 (the bodies' listing) failed on `::reglanguage`, which PG17 has no type for; the bodies are in round 5's `g17` F listing, so no claim rests on K11 (NIT-2). The pairs `UPDATE ca SET i = 2` → `int48lt`, `INSERT INTO dd (a) VALUES (1)` with `length` revoked → `length`, and `SELECT count(*) FROM ca WHERE i > 20` runs, come from round 5's `g19` X02, `g18` K04 and `g17` C03.

This gate's one probe, `pg/g20.sql` (sha256 `b7c33e80fa0265e4…`, output `b0304cc031ea450a…`), one container on the doc's pinned image through `nb-podman run --rm --network=none --user postgres`, removed after (`podman ps -a` shows only an unrelated container, eight months old), as `r2`:
- E01 `UPDATE ca SET i = 2` with `ca` empty, `int48lt` revoked → `UPDATE 0`; E02 the same `WHERE false` → `UPDATE 0`;
- E03 with one row in `ca` → 42501 `permission denied for function int48lt`; E04 one row, `WHERE false` → `UPDATE 0`;
- E05 `INSERT INTO gc (i) SELECT 1 WHERE false` with `int4mul` revoked → `INSERT 0 0`.

PG17 prepares a written row's CHECK and generated expressions on the first row (`ExecRelCheck`, `ExecComputeStoredGenerated`), so these checks depend on data. Draft 4 records them always, which is stricter (§8 O-8), but the §5.2 pair's "17.11 denies" needs a row the fixture does not state: F10.

## No regression
The word diff of the doc against rework 4's application (ce2a5c8a) removes only: `relation`'s row end (extended), "comparison" → "type-family" (NIT-1), step 1's "statement" (extended), the fixture's `r2` sentence end (extended with the grants), the two R4 mutant pairs (replaced), "constraint exclusion" from O-9's out-of-scope list (R1), and the changelog's counts (95 → 98 mutants). Q-1, R1's aggregate rule, F1, T-7, Q-2, the type-family closure's steps 2–4 and O-9's partial-index constraint are unchanged text; Acceptance lines 5 and 6 hold each, and the planted faults `q1-dropped`, `q2-output-only`, `r1-rule-gone`, `f1-rule-gone`, `t7-rule-gone`, `tfc-*` and `o9-gone` are caught. The §5.2 pair removed from the two mutant definitions (`NOT (i < 1)` with `int4ge`, `NOT (tx ~<~ 'a')` with `text_pattern_ge`) stays in §5.2's closure pairs.

## Findings
None blocking.

**NIT-2.** `rw5/pg/s4k.sql` K11 used `::reglanguage`, which does not exist; the author's material, not the doc, and no claim rests on it.

## Follow-ups
- **C-2-SPEC-4-F10 (spec, small; or with C-2g).** A written row's CHECK constraint, default and stored generated expressions are checked by PG17 per written row, prepared lazily on the first (`g20` E01–E05: `UPDATE ca SET i = 2` runs on an empty `ca` and is denied `int48lt` with one row). §5.2's pairs `UPDATE ca SET i = 2` → `int48lt`, `INSERT INTO ca VALUES (1)`, `INSERT INTO dd (a) VALUES (1)` and `INSERT INTO gc (i) VALUES (3)` therefore hold on 17.11 only where a row is written; §6 states no rows. §6 should say `ca` (and `gc`) hold a row (as `s4k` had), or the pair should name the row, and §8 O-8's list should name a statement that writes no row (`UPDATE ca SET i = 2 WHERE false`, `INSERT INTO gc (i) SELECT 1 WHERE false`) as running on 17.11 and failing here. C-2g's corpus must seed those rows before it compares outcomes. The rule itself (record always) is unchanged.

## Implementation plan (after merge)
- **A (the implementing C-2 card, privilege part, tier R), with C-2f-F1 to F5 folded in.** §1.2's type rows (`input`, `output`, `equality`, `hash`), `OperatorRow.negator`, `type_families`, `family_operators`, `family_procs`, `relation`'s CHECK, default and generated expressions and index access method, and `function_body`; the double's rows for them; §5.1's Q-1, R1 aggregate, F1 (subquery side), T-7 (hashed lists), the type-family closure (steps 1–4, step 1 fed by CHECK, default, generated and body calls), the CHECK/default/generated/SQL-body bullets and their order; the 98 mutants, each run on the crate. Folded: C-2f-F1 (coerce an INSERT source per leaf, `coerce_query_to_columns`, plus the array-assignment row; holds the C-5/C-6 block), C-2f-F2 (rows killing G2, G7, H1, J1, J3), C-2f-F3 (the aggregate over a VALUES output column in an ORDER BY subquery: XX000 on 17.11), C-2f-F4 (bound double-bound aggregate arguments: the 574-byte, 45 s, 16,383-entry DoS; must land before any network-facing caller), C-2f-F5 (VALUES (a) on the row path, RETURNING t.a, parenthesized ORDER BY numbers, parser-surface items).
- **B (B-4a's constraints).** Reads `pg_type`, `pg_opclass`, `pg_amop`, `pg_amproc`, `oprnegate`, and binds each relation's CHECK, default and stored generated expressions and each SQL function's body calls (`prolang`, `prosqlbody`/`prosrc`); holds btree and hash indexes only (F7), and refuses a partial index or a relation with one, partitions and expression indexes (O-9, F6) until a card admits them, which then re-runs `s4h`, `s4i`, `s4k` over it.
- **C-2g.** Corpus gains cross-type IN/ANY/EXISTS subqueries, two-argument DISTINCT aggregates, a UNION ALL over a CHECK-constrained table, DML on tables with CHECK, non-constant defaults and generated columns (with a row present, F10) and SQL-bodied functions and operators; its sweep covers Q-1, Q-2, the closure and these once card A's rows exist. The block on `privileges::check` (C-5, C-6) waits for card A.
