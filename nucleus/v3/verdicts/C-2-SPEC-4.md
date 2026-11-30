Card: C-2-SPEC-4
Class: spec
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: T3 review sub-agent (Claude session 9f5d0ebc-f2f2-4972-accb-cf00417e1e5a) for thread 45584af2-e651-490e-862c-3402320cffa3, the independent confirming P gate of spec card C-2-SPEC-4 rework 1 (this agent wrote neither the card, its applications 8dd9d120 or cea160a4, nor any part of draft 4, and is not the orchestrator)
Date: 2026-11-30
Gate-exit: GATE EXIT=0
Commit: cea160a4c9e049ab77fb7a9dff35e2dc33c6ccbc
Mutants: spec text, none in code; each of the 5 new mutants judged against its pair as written (all killed: PRIV-AGG-DISTINCT-EQ-UNRECORDED by `string_agg(DISTINCT v, ',')` denied texteq; PRIV-AGG-DISTINCT-ONE-ARG by `count(DISTINCT v)` running; PRIV-SUBQUERY-EQ-UNRECORDED by `SELECT c IN (SELECT a FROM u) FROM t` denied int4eq; PRIV-SAOP-HASH-UNRECORDED by `i IN (1, …, 9)` denied hashint4; PRIV-SAOP-NOT-IN-EQ-UNRECORDED by `i NOT IN (1, …, 9)` denied int4eq), each pair re-observed on PG 17.11 by this gate (g9). The card's 25 planted doc faults re-run (check4.sh, own copy): 25 of 25 caught in both locales, on the lines the card names. The gate's own 4 planted faults (T-7's threshold 9 → 8; date's hash function renamed; `= SOME` dropped from F1's rule; R1's place in the order dropped): 4 of 4 caught (lines 5 and 7, or 7), in both locales
Followups: C-2-SPEC-4-F3

## Verdict in brief

**REWORK**, on `cea160a4c9e049ab77fb7a9dff35e2dc33c6ccbc`. The mechanics are exact. R1, R2, F1 and F2 are written soundly and match 17.11, every outcome this gate re-ran holds, and the previous verdict's findings are closed. Two defects remain, both in T-7's new text, and both are small:
- **R1.** B22 does not record a list's hash function when the array of `= ANY`, `= SOME` or `<> ALL` is "a column reference". When that column belongs to a FROM subquery or a one-row VALUES whose output is a constant array, 17.11 pulls it up, folds it, hashes it, and checks the hash function. For `<> ALL` it also checks the negator's equality. So draft 4's record is **weaker than 17.11** there.
- **R2.** The NOT IN and `<> ALL` rule records "the operator's negator `=`". §1.2's `operators` row gives no negator, and no sentence says which function it is. As written, the rule cannot be implemented through the catalog trait.

One spec gap predates this draft and goes to a follow-up: C-2-SPEC-4-F3, the equality of a Memoize cache key.

## Mechanics
- **Card.** `cards/C-2-SPEC-4.local.md`, sha256 `8302efa869bc34ec62ea8457930872253f9ceaa4ec3fd30b05ae75a6d429c668`, 38 blocks. It is byte-identical to the author's `rw1/C-2-SPEC-4.local.md`.
- **Branch.**
  - 467a8701 reverts 8dd9d120. `git show 467a8701:nucleus/v3/docs/C-2-binder.md` is draft 3 byte for byte (sha256 `16dfcbc3…c96b`, the Base line's value).
  - cea160a4 applies the card. Its doc has sha256 `79ff68c6d873b9e9f0aa15baa5b0a153629e5802e909ac0d789616205c84ef59` and 338 lines. That is byte-identical to the author's `rw1/draft4.expected.md`.
- **Own application.** `myapply.py`, the previous gate's independent parser, copied into this gate's scratch. It checks that each Old occurs once in the base and once at its turn, in file order, with no overlap. On scaffold 17c8758c's doc, with date 2026-11-30, it gives `blocks 38` and 338 lines, **byte-identical** to the tip's doc. `apply_blocks.py --reverse` on the tip's doc gives draft 3 byte for byte.
- **Scaffold and trial merge.**
  - The scaffold is `17c8758cfdac2f1a09ddd67223b31af0ca370dec`, and its doc is still draft 3 (sha256 `16dfcbc3…`). The merge base with the tip is f8ae9660. The scaffold's 13 commits since then touch only `nucleus-store` and two other cards' verdicts, nothing in `nucleus-sql`, `docs/` or this verdict file.
  - `git merge-tree --write-tree nucleus/v3-scaffold cea160a4` exits 0 with no conflict (tree `17b78b31…`).
- **Scope.** `git diff --stat nucleus/v3-scaffold...cea160a4` shows `nucleus/v3/docs/C-2-binder.md` (+71 −31) and this verdict file. The doc is in Touch only, and no protected path is touched. The worktree is clean.
- **Against the first application.** The doc changed in 13 hunks relative to 8dd9d120, and every one is a rework item (R1, R2, F1, F2, T-7, NIT-1, NIT-2) or its Status/Changelog line. Nothing the previous verdict confirmed was removed or narrowed: Q-1, Q-2, D-3, D-4, D-5, §3.6's typmod, §3.4's arrays, §4's locking text, the §5.2 pairs and B37's earlier items are all unchanged.
- **Acceptance lines 1–9.** Extracted from the card by this gate's own script (`acc_lines.txt`, sha256 `23c5f31a…95dd`, 10 lines). They were run on a fresh `--no-local` clone at cea160a4, with `nucleus/v3-scaffold` at 17c8758c, and pass 9 of 9 both in the default locale (en_CA.UTF-8) and under `LC_ALL=C`. Line 10 is the fresh-gate below.
- **Interim Acceptance rule (TOOL-LISTLINE-1-F2).** No Acceptance line takes `cargo test`'s stdout, and line 10 runs `gate.sh` plainly, so no line is weak.
- **Dry run.** The gate re-ran `check4.sh` (sha256 `28ea56a6…bf506`) from a copy, so the author's `dry/` is untouched, with the copy's `runacc.py` (`fe43b993…`) and `apply_blocks.py` (`72b6a913…`).
  - The revert gives draft 3, and the applied blocks equal `draft4.expected.md`. The clean pass is ok in both locales.
  - **25 of 25 planted faults are caught,** each on the lines the card names and in both locales: the 11 from the first version, rework 1's 11, T-7's 2, and the stray file (line 9).
  - The fresh-from-scaffold application gives the same bytes, and the numstat is `71 31`.
- **Own faults.** Each was committed on the dry repo, run through `runacc.py` in both locales, then reset, and each was caught:
  - T-7's "number 9 or more" made 8 (lines 5, 7);
  - date's hash function renamed `date_hash` (line 7);
  - `= SOME` dropped from F1's rule (lines 5, 7);
  - R1's place in the order dropped (lines 5, 7).

## Fresh-gate
- **Command.** The scaffold's `fresh-gate.sh` was extracted through a `--depth 1 --no-local` clone with no `EXTRACT FAILED`, and the clone printed scaffold id `17c8758cfdac2f1a09ddd67223b31af0ca370dec`.
  - `fresh-gate.sh` has sha256 `40a5b232a5ac2c0cd1629ab6f7aa24396e1a6379d36db536a96a84ba35404899`.
  - `git-env.sh` has sha256 `8a784782b42b094ff82e5ad1b497feadab49e2a2f05328d765ae5eca0b073977`.
- **The run.** It was prefixed `systemd-run --user --scope --quiet -p CPUWeight=10000 --`, with `CARGO_TARGET_DIR=$HOME/.cache/nv3-target/gate-C-2-SPEC-4`, and ran as a background task, which the gate waited for. stdout and stderr went to files. Its lines, verbatim:
```
fresh-gate: commit cea160a4c9e049ab77fb7a9dff35e2dc33c6ccbc
fresh-gate: base 17c8758cfdac2f1a09ddd67223b31af0ca370dec
fresh-gate: checks passed (5160 files hashed in 3.29 s)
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
- **Result.** stderr was empty, and the command exited 0.
  - None of FAST-TRACK §3's known load or zombie rows occurred, and there was no SIGTERM, so no re-run was needed. `$fg` was removed afterwards.
- **Host smoke.** The card has no `## Host smoke` section. It adds no code, so nothing in it calls `systemd-run` or a bus. This gate's PG runs went through nbench's `nb-podman` alone, with no relay.

## PG 17.11 (the gate's own runs)
- **How they ran.** Each file ran through `nucleus/v3/bench/nbench/bin/nb-podman run --rm --network=none --user postgres -v <dir>:/work:ro,Z`, image `docker.io/library/postgres@sha256:2d2b8998d31037bf721cfdf764d76ba74171b4fab3431b7f72c27c56ddbdf9e3`, with `version()` = `PostgreSQL 17.11 (Debian 17.11-1.pgdg13+2)`.
  - One container at a time, each removed after its run (`podman ps -a` shows only an unrelated container, eight months old). `CARGO_BUILD_JOBS=2` was set.
  - The runner is card C-2f's `run.sh` (`13d6d0a9…efe3b`).
- **Files,** in `~/.cache/nv3-review/gate-C-2-SPEC-4-c2/pg/`:

  | Probe | .sql | .out |
  |---|---|---|
  | g9 | `c3ffce0e…` | `0dd5c025…` |
  | g10 | `d3a1bdd3…` | `4ef8da6c…` |
  | g11 | `b2ed1f1f…` | `75015e40…` |

  Two `\echo` headings in g9 (F08, R04) hold an apostrophe and are cut in the output. Their statements ran, and no outcome is affected.
- **The fixture** is the card's: tables t, u, tv; role r2 with SELECT on every table. Revokes are from PUBLIC, and statements run as `r2`.

**The author's record, spot-checked.** Every labelled row was parsed out of `s4c.out`, `s4d.out`, `s4e.out`, `s4f.out` and `s4f0.out`. Each outcome matches what the card quotes for it:
- CAT1–CAT3;
- A01–A25, B, F01–F14, O01–O16 and W6–W23;
- S01–S75, T01–T05, H1–H6 and E01–E03;
- P01–P19, T01–T33, N01–N06, O01–O03 and X01–X07.

`s4a.out` differs from the first version's only in the two NIT-3 headings (6 diff lines), and its `unterminated` count is now 0. `crate/f2.out`'s six messages are B21's.

**Re-observed as the card says (g9, g11):**
- **T-7, with `hashint4` revoked.**
  - Denied: 9 elements (H01), 9 constants and a column (H04), and NOT IN of 9 (H10).
  - Run: 8 elements (H02), 8 constants and a column (H03), `= ALL` and `<> ANY` of 9 (H06, H07), the cross-type `i IN (1::int8, …)` and `i = ANY ('{…9}'::int8[])` (H08, H09), and an outer column with 8 constants (H05). Of those, H05 is recorded, and is stricter.
  - Run, recorded: `= ANY (NULL::int4[])` (H11), which is stricter.
  - With `int4eq` revoked: NOT IN of 9 and `<> ALL` of 9 are denied `int4eq` (N01, N03), and NOT IN of 8 runs (N02).
- **T-7's O-8 entries all run:**
  - the array constant of 8, `(SELECT 9)`, `extract(…)`, `ARRAY[i ×9]`, `1 IN (…9)` and `false AND …` (K01–K06);
  - NOT IN of 9 with `int4ne` revoked (K07).
- **F1, with `int4eq` revoked.**
  - Denied: the hashed `c IN (SELECT a FROM u)`, the correlated IN in WHERE, and EXISTS in a select list (F01, F03, F04).
  - Run: `= ALL` and `<> ALL` (F02, F05).
  - Run, as B22's WHERE-only scope says: EXISTS whose correlation is in an inner ON, in a select list and in WHERE, and EXISTS whose correlation is in a FROM subquery's WHERE (F06–F08). Neither path takes these, since `convert_EXISTS_sublink_to_join` and `convert_EXISTS_to_ANY` refuse a subquery that references the parent outside its WHERE.
  - O-8's entries run: the correlated IN in a select list, the correlated NOT IN, WHERE NOT EXISTS, the hashed subquery never started, and EXISTS with HAVING (K10–K14).
- **R1.**
  - With `texteq` revoked: `string_agg(DISTINCT v, ',')`, the same over no rows, and the same over a FROM subquery's constant are denied (R01, R03, R04). `count(DISTINCT v)` runs (R02).
  - `corr(DISTINCT i, i)` runs with `int4eq` revoked (R05), and `corr(DISTINCT i, n)` is denied `float8eq` (R06).
  - O-8's unread-output entry runs (K20).
- **R2, as rewritten.** B10 matches the previous gate's `g7` and the author's `s4c` W1–W23, and C-2e's merged W1–W3 rows. Nothing was re-run here; the sources were compared line by line.

## Findings

**R1 (REWORK): T-7's "column reference" exception is weaker than 17.11.**
- **What draft 4 says.** In B22, an `= ANY`, `= SOME` or `<> ALL` qualifies "over an array that is neither a column reference nor an `ARRAY[…]` of fewer than 9 elements …". D-1b says the same.
- **What 17.11 does.** Take a column of a FROM subquery, or of a one-row VALUES, whose output is a constant array. 17.11 pulls the subquery up and replaces the column by the constant (`pull_up_subqueries` runs before `preprocess_expression`). It then folds the comparison and hashes it, exactly as for a literal. Observed with `hashint4` revoked, as `r2` (`g9`, `g10`):
  - **Denied `permission denied for function hashint4`:**
    - `SELECT 1 FROM tv, (SELECT '{1,2,3,4,5,6,7,8,9}'::int4[] AS arr) s WHERE i = ANY (s.arr)` (E01);
    - the same with `ARRAY[1, …, 9] AS arr` (E02), and with `<> ALL` (E03);
    - `SELECT i = ANY (s.arr) FROM tv JOIN (SELECT ARRAY[1, …, 9] AS arr) s ON true` (E04);
    - the column read as an outer reference in a scalar subquery (E05);
    - `(VALUES (ARRAY[1, …, 9])) s(arr)` (E06);
    - a USING merged column of two such subqueries (E09);
    - `(SELECT ARRAY[1, …, 9] AS arr FROM u) s` (E10).
  - **The plan.** `EXPLAIN (VERBOSE)` of E02 shows `Filter: (tv.i = ANY ('{1,2,3,4,5,6,7,8,9}'::integer[]))` (P01).
  - **The negator.** With `int4eq` revoked, `SELECT 1 FROM tv, (SELECT ARRAY[1, …, 9] AS arr) s WHERE i <> ALL (s.arr)` is denied `int4eq` (N04).
  - **Run (controls):**
    - the subquery kept by `OFFSET 0` (E07);
    - 8 elements, as `ARRAY` or as a typed literal (E08, E14);
    - the column on a LEFT JOIN's nullable side (E12), which keeps a placeholder;
    - an IN list of 8 constants and a pulled-up constant column (E11), which the parser splits off before folding. So IN lists are exact, as D-1b says.
- **The record** holds `int4eq` alone for E01 and `int4ne` alone for N04. `check` passes them, which is weaker than 17.11 for slice statements: FROM subqueries, VALUES and USING are all §4 forms. D-1b's "never weaker on any shape observed" does not hold for this shape, which the card did not probe.
- **The fix,** a text change with pairs:
  - **Narrow the exception** to a column that names a table's column, directly or through FROM subqueries whose output is that column. Every other array then qualifies:
    - a column of a FROM subquery or VALUES whose output is an expression;
    - a merged column;
    - an outer reference to either.
  - **Add O-8 entries** for the ones 17.11 does not fold. E07 (`OFFSET 0`) and E12 (a nullable side) run there and are recorded here.
  - **Add §5.2 pairs:** E01, E02 and E06 denied `hashint4`; N04 denied `int4eq`; E07 and E12 among the stricter.
  - **Add Acceptance phrases** for the new wording.

  An alternative is to drop the exception for every column, which is stricter for array columns of tables (O-8). This gate recommends the narrow form, as T-7 is written "as 17.11 checks it".

**R2 (REWORK): the NOT IN / `<> ALL` negator has no source in §1.2.**
- **What draft 4 says.** B22 records "the operator's negator's function, for NOT IN and `<> ALL`", and decides hashing on "its operator (for NOT IN and `<> ALL`, the operator's negator `=`)".
- **What §1.2 gives.** The `operators(schema, name, arity)` row gives "id, argument types, result type, implementing function". There is no negator, and the crate's `OperatorRow` has none either (`src/catalog.rs:126`). No sentence names the negator's function in another way.
- **Why it matters.** Brief point 3 asks that §1.2's fields cover every rule that uses them, and this rule cannot be implemented through the trait as written.
- **The fix,** either of:
  - (a) Say that the negator's function is the equality function (§1.2) of the operator's input type. For every §3.1 type, `<>`(T, T)'s negator is `=`(T, T) (`s4f0` CAT3), whose function is §1.2's equality: varchar through text's `<>`, `texteq`. This needs no trait change, and this gate recommends it.
  - (b) Add the negator (`pg_operator.oprnegate`) to the `operators` row, with B-4a reading it.

  Either way, add one Acceptance phrase.

**Checked and sound:**
- **R1's rule** (option (a)) matches `build_pertrans_for_aggref` and every A, B, F and O row, and the type is taken after coercion (F10, F11). Its place in D-1's order is stated, and O-8's dropped-output entry runs (K20).
- **R2's rule:** B10 binds the item first, then fails it as an output column or for an aggregate in VALUES, as 17.11 and C-2e's rows do.
- **F1's rule** records every denied shape in S, T and E, leaves every control unrecorded, and puts every recorded shape that runs into O-8 (S33, S14, S17, S23, S55, T04, E03). Recording correlated IN is needed (T02, F03). The btree-only date/timestamp operator is never weaker (S55 is in O-8, S56 is denied).
- **F2:** §4's two names match `crate/f2.out`.
- **T-7's IN-list rule** is exact for column elements (T15, T16, H03, E11) and conservative for elements that may not fold (O-8). Cross-type operators and array types are excluded correctly (X01, X02, X04, P18, P19, H08, H09). The negator is checked in place of `<>`, with O-8's `int4ne` entry (N01–N06, K07). §1.2's hash list matches CAT3 for all 19 rows.
- **§1.2's TypeRow fields:**
  - equality is used by Q-1, R1, F1 and T-7's negator once R2 is fixed;
  - input and output by Q-2;
  - hash by T-7.

  Each is listed per §3.1 type, read from `pg_type`, `pg_opclass`, `pg_amop` and `pg_amproc`, and held in the fixture (B26). With R2 fixed, the set is complete for every rule.
- **O-8's new entries are each strictly stricter.** Every statement they list runs on 17.11 (author's record; K01–K20 here), and is recorded here.
- **The previous verdict's findings are closed:**
  - R1 and R2 as above;
  - NIT-1: B37 cites `textcat` and `texteq` examples with no `=` of their own (O10–O15);
  - NIT-2: B22 says array-to-string is one conversion;
  - NIT-3: the `s4a` headings are fixed;
  - C-2-SPEC-4-F1 is folded as ruled;
  - C-2-SPEC-4-F2 is folded.

**NITs** (card text, not the doc):
- **NIT-1.** D-2's code guidance and "For the orchestrator" item 2 have `TypeRow` gaining `input`, `output` and `equality`, but not `hash`, which §1.2 now gives. Item 2 also omits D-1b from the implementing card's list, and "Draft 4's Q-1, Q-2, R1 and F1 widen `check`'s denials" omits T-7.
- **NIT-2.** B22's "when its operator … has one input type" reads more plainly as "whose two input types are the same type".

## Implementation consequences (draft 4 as reworked)
These are the previous verdict's consequences, updated for R1, F1 and T-7, and for this verdict's R1 and R2.

- **(A) A tier-R privilege card, based on C-2f's merge.** It edits the same `statement.rs`, `bind/query.rs`, `bind/expr.rs`, `priv.rs`, `priv_record.rs` and `priv_check.rs` that C-2f does. It does:
  - **The catalog.**
    - `src/catalog.rs` `TypeRow` gains `input: FuncRef`, `output: FuncRef`, `equality: Option<FuncRef>` and `hash: Option<FuncRef>`.
    - `src/types.rs` `type_row`'s three fallback arms gain the four fields.
    - The double (`tests/support/mod.rs`, `TypeRow` at :177 and :191, `impl Catalog for MemCatalog` at :849) gains §6's rows, including the `pg_amproc` hash functions.
    - With R2's fix (a), `OperatorRow` is unchanged; with (b), it gains `negator`.
  - **Q-1, R1, F1 and T-7's record** (D-1, D-1a, D-1b), each as rule g in §5.1's order:
    - GROUP BY, DISTINCT and set-operation equalities, from the type row, not from `operators(pg_catalog, "=")`;
    - the arguments of a DISTINCT aggregate with two or more arguments, after their coercion;
    - the subquery side's equality of an IN, NOT IN, `= ANY` or `= SOME` subquery, and of each correlated `=` AND-term in such a subquery's or an EXISTS's WHERE;
    - for a list that qualifies, the negator's equality (NOT IN, `<> ALL`) and then the hash function. The list needs counting of IN elements that refer to no column of their query, and the array-shape test of this verdict's R1 fix.
  - **Q-2 (D-2):** the output, then the input function, at every cast by I/O, the element types' functions for array-to-array, and `array_out`/`array_in` for array-to-string.
  - **The rows.**
    - §5.2's new pairs as `t_priv_check` rows: the aggregate bullet, the subquery bullet, the list bullet and its per-type family, the I/O bullets, and the stricter list.
    - The 11 I-PRIV-RECORD mutants.
  - **The `t_priv_record` rows that change:**
    - :316 gains `int8out` and `textin`;
    - :646 gains `int4eq`;
    - :662 gains `texteq`;
    - :860 gains `int4eq`;
    - :1154 gains `texteq`;
    - :1159 gains `array_eq`;
    - C-2f's UNION and INTERSECT rows (Table 2a's H03, H12, H21 and HI1, and N3) gain their equality.

    The tier-R gate checks that no other row changes.
- **(B) A tier-F card, which may ride with (A):**
  - D-3: the merged column as a reference, with a new `Head` in `statement.rs` (an api-surface change), every walk following it (`priv.rs` included), MERGED-COPIED, and the chained-merged-cast pair as its privilege guard. The `tests/bind_limits.rs:226-231` comment changes.
  - D-4: type keywords in function position → 42601.
  - D-5: `ARRAY subqueries` renamed from `subquery arguments` (`bind/expr.rs:993`).
  - D-8: the W rows C-2e and C-2f do not hold (W4, W5, W8–W12 and the VALUES forms).
  - D-9's two forms as `t_bind_surface` rows.
  - The §2.4, §2.6, §3.1, §3.8 and §4 pairs not yet rows.
- **C-2f (running against draft 3)** needs no amendment, and nothing it asserts conflicts with draft 4. The equalities its UNION and INTERSECT `t_priv_record` rows lack, and the I/O functions its `t_bind_types` row R1 says the cast does not carry, are (A)'s to add.
- **C-2g (held; `~/.cache/nv3-review/C-2f-card/C-2g.local.md`) must change before launch:**
  - **(i) D-7 and Work 3.**
    - Take the equality from §1.2's type row, not `operators(pg_catalog, "=", 2)`.
    - Order the equalities by D-1: after every expression function of the statement, query by query, with each query's GROUP BY, then DISTINCT aggregates, then DISTINCT, then set operations.
    - Replace "an aggregate's DISTINCT is not recorded" by R1's rule.
    - Better, move Work 3 into (A) and base C-2g on (A), so that C-2g only sweeps.
  - **(ii) `known.tsv`.**
    - Drop `pending Q-2`, since Q-2 is ruled.
    - Add `O8` over-fn kinds for draft 4's stricter calls:
      - the I/O functions of a column, a typed NULL, or an unread or array conversion;
      - a constant GROUP BY or DISTINCT item;
      - a DISTINCT aggregate in a dropped output;
      - the subquery side's equality where 17.11 runs the subquery row by row, or does not start it;
      - a list's hash function where the array does not fold, and `int4ne` under a hashed NOT IN.
    - An under-record of a hash function, a subquery-side equality or a DISTINCT aggregate is never `O8`.
  - **(iii) The corpus**, which must be re-generated and re-recorded, with new sha256 values in Work 1. Add:
    - cross-type IN, `= ANY`, NOT IN and EXISTS subqueries, correlated and not (F1);
    - two-argument DISTINCT aggregates: `string_agg`, `corr` (R1);
    - IN and NOT IN lists of 8 and 9 constants, and `= ANY` and `<> ALL` over arrays of 8 and 9 elements, as typed literals, `ARRAY[…]`, a FROM-subquery column and a VALUES column (T-7 and this verdict's R1);
    - cross-type joins under hash and merge joins off, if C-2-SPEC-4-F3 is ruled in.

    Its scenarios need revokes of `hashint4`, `hashtext`, `int4ne` and the other hash functions, and of the subquery side's equalities.
  - **(iv)** `Blocks:` the block on `privileges::check` (C-5, C-6) lifts only after (A), C-2f, C-2g, and C-2-SPEC-4-F3's ruling.
- **Order:** this card's rework 2, then (A) on C-2f's merge (with (B) alongside or after it), then C-2g rebased on (A).

## Follow-ups
- **C-2-SPEC-4-F3: a Memoize cache key's equality (spec, security; pre-existing since draft 1; needs an orchestrator ruling like F1).**
  - **The gap.** On a parameterized nested loop, 17.11 may put a Memoize node over the inner side, keyed by the outer side's join expressions. `ExecInitMemoize` builds the key comparison with `ExecBuildParamSetEqual`, which checks EXECUTE on each key's equality: the type's own equality (`check_memoizable`'s `lookup_type_cache(…, TYPECACHE_EQ_OPR)`, read from the sources), not the join operator's function. For a cross-type join clause, that is a function the record does not hold.
  - **Observed** (`g9` M00–M04, `g10` M10–M12), with `mx(c int8)` of 20,000 rows and `my(a int4)` of 100,000 rows indexed on `a`, analyzed, as `r2`, with `int8eq` revoked:
    - `SELECT count(*) FROM mx JOIN my ON mx.c = my.a` runs under default settings (a Merge Join, M00/M01).
    - With `enable_hashjoin` and `enable_mergejoin` off, its plan is Nested Loop → Memoize (Cache Key: mx.c) → Index Only Scan (M10, plan shown with nothing revoked). It is denied `permission denied for function int8eq` (M03, M12), and so is its EXPLAIN (M02).
    - With `enable_memoize` off too, it runs (M11).
    - With `int4eq` revoked instead, it runs (M04): the key is the outer side's.
  - **The record** holds `int84eq` alone, so drafts 1–4 are weaker than 17.11 on any plan that memoizes. The planner settings are a session's own (`SET enable_hashjoin = off` needs no privilege), and Memoize is a default-on plan whose choice rests on statistics. This gate did not get it chosen under default settings: its one attempt (M20/M21) chose a merge join.
  - **The fix.** A spec card rules on it. For example: record, for a join clause or WHERE term that calls an `=` operator with one side over one relation and the other over another, and whose two input types differ, the equality (§1.2) of each input type, either side being a possible outer. Or put it in O-8 as a stricter record. Add pairs, a mutant and C-2g corpus rows.
  - **Not yet observed,** and the spec card should probe it: whether a memoized parameterized semi join (an IN or EXISTS subquery) checks the outer side's equality too.
  - **The block** on `privileges::check` should wait for the ruling.
