Card: C-2e
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: claude-code review subagent session ecfaab5a-dad8-42e5-903e-96344416f98a, T3 delegated task (C-2e P gate, risk tier R, effort max), parent thread 45584af2-e651-490e-862c-3402320cffa3
Date: 2026-11-30
Gate-exit: GATE EXIT=0
Commit: 74d589276bd2246ddfcc2a58a8ceca19d632658e
Mutants: ARRAY-LENGTH-COERCION-DROPPED -> t_bind_types+t_priv_record+t_priv_check, ARRAY-TARGET-TYPMOD-DROPPED -> t_bind_types+t_priv_record+t_priv_check, ARRAY-ELEMENTS-TYPMOD-BLIND -> t_bind_types+t_priv_record+t_priv_check, ELEMENT-TO-ARRAY-SKIPS-TYPMOD -> t_bind_types+t_priv_record+t_priv_check, ARRAY-LENGTH-EXPLICIT-LOST -> t_bind_types, COMMON-TYPE-FIRST-TYPMOD -> t_priv_record+t_priv_check, SUBQUERY-QUERY-OUTPUTS-STALE -> t_bind_types, G9 SUBQUERY-OUTPUTS-STALE -> t_bind_types, ORDER-AGGREGATE-GUARD-REMOVED -> t_bind_surface, SET-ORDER-BY-EXPRESSION-BINDS -> t_bind_surface, SET-ORDER-BY-IN-LEFT-ARM -> t_bind_surface, NO-LEVEL-COLUMN-SOUGHT -> t_bind_surface, gate's own O1 ORDER-REFUSAL-KEPT-IN-SUBQUERY -> t_bind_surface, O2 VALUES-AGGREGATE-AS-SET-OPERATION -> t_bind_surface, O3 BODY-READ-ONE-PAREN -> t_bind_surface, O4 ORDER-BY-AMBIGUOUS-NOT-FOUND -> t_bind_surface, O5 ARRAY-TYPMOD-FIRST-ELEMENT -> UNCAUGHT (C-2e-F1), O6 LEFTMOST-ORDER-ITEMS-NEVER -> t_bind_names+t_bind_surface+t_priv_record+t_priv_check, O7 REFUSAL-MET-NOT-SET -> t_bind_surface, O8 ARRAY-NOTICES-DROPPED -> t_bind_types, O9 SET-ORDER-DETAIL-HINT-SWAPPED -> t_bind_surface, O10 ONE-ELEMENT-ARRAY-TYPMOD-GIVEN -> t_bind_types+t_priv_record+t_priv_check, O11 ARRAY-ROW-VARCHAR-ONLY -> t_bind_types+t_priv_record+t_priv_check, O12 FIND-RELATION-NO-LEVEL-SKIPS-USAGE -> UNCAUGHT (NIT-5), O13 COMMON-STEP1-TYPMOD-ALWAYS-NONE -> t_priv_record+t_priv_check, O14 SUBQUERY-QUERY-OUTPUTS-FROM-OLD -> t_bind_types, O15 NESTED-SET-OPERATION-LEFT-ARM -> t_bind_surface, verdict C-2d's 15 and its gate's G1-G15 but G9 (now this card's row 8), verdict C-2c's nine and its X2/X5/X7, and verdict C-2b's rows 1-20 and G3-G5, re-applied on this tip -> all 64 caught
Followups: C-2e-F1, C-2e-F2, C-2e-F3, C-2e-F4, C-2-SPEC-3-F2, C-2-SPEC-3-F3

## Summary
The card's work is correct and complete as the card states it, and the
fresh-gate run is green (`GATE EXIT=0`).
- **C-2d-F1 is delivered for every statement the verdict and the card
  name.** An explicit cast, a typed constant, an element cast to its array
  and an ANY operand's array to a typmod'd array type now carry the element
  type's length coercion, and its function is recorded. A13, V3, A13b,
  A13c, V2, A15, V8 and the card's other rows are denied here as on PG
  17.11. So are the gate's own positions (GROUP BY, HAVING, ALL, CASE, a
  UNION arm, JOIN ON, an aggregate argument, COALESCE, a LIMIT subquery)
  and the time and timestamptz arrays. The base passes each.
- **C-2d-F2 is delivered.** A coerced operand's three output lists are one.
  G9 dies, now as the card's row 8.
- **C-2d-F3 is delivered.** The six routes refuse, each as 17.11 ends it or
  with a 0A000 of ours. 159 statements probed on the tip panic nowhere. The
  base panics on 22 of them: 4 are rows of the card's tables (L2, L3, g2,
  g8), and 18 are new besides the card's 36.
- **Mutants.** All 12 card mutants die. Of the gate's 15, 13 die (O5 and O12
  survive). The 64 mutants of verdicts C-2d, C-2c and C-2b, re-applied on
  fresh extracts of this tip, all die.

**C-5 and C-6 stay blocked. The block on `privileges::check` is not lifted.**
It passes from C-2d-F1 to **C-2e-F1** and **C-2e-F2** (both tier R). No card
may call `check` until both merge. The hunt found three classes of statement
that PG 17.11 denies and this tip's `check` passes. Each was observed by the
gate on 17.11 and each passes at the base too, so none is a regression:
- **A typed NULL cast or assigned to a typmod'd array.** This is C-2d-F1's
  own class: `SELECT NULL::varchar(2)[]`, `CAST(NULL AS varchar(3)[])`,
  `NULL::numeric(3,1)[]`, and `INSERT`/`UPDATE` of NULL into a
  `varchar(2)[]` column. Work 1 rule 3 kept "a typed NULL takes the
  typmod, as at the base", which 17.11 contradicts for an array target.
- **A common type with a NULL input.** The common type takes the typmod its
  known inputs share, card C-2a's last step. A NULL input then takes it
  with no node. So CASE, GREATEST, UNION, INTERSECT, VALUES and `ARRAY[…]`
  with a NULL hide the length coercion 17.11 keeps on an outer cast or an
  assignment. This card's `ARRAY[…]` typmod inherits the fault. The same
  step makes the T-4 over-record a wrong result: an unknown literal gets a
  length node that fails at evaluation where 17.11 returns the value.
- **INSERT … VALUES with ORDER BY, LIMIT, OFFSET or FOR UPDATE.** The binder
  drops those clauses. What they read and call goes unrecorded, and
  `… VALUES (1), (2) LIMIT 1` would write two rows where 17.11 writes one
  (T-9(b)).

Two findings are not privilege gaps:
- **C-2e-F3.** The ORDER BY of a body that is not one SELECT sees no names
  and differs from 17.11 in several error paths (T-6, T-7).
- **C-2e-F4.** `x::T[]` builds a one-element array where 17.11 converts by
  I/O or refuses (T-9(a)).

Nothing calls `check` yet, so merging opens no path, and the merge strictly
improves the record.

## Gate run
- **Extract.** Scaffold `fresh-gate.sh` and `git-env.sh`, extracted through
  GATE-PROMPT step 1's shallow `--no-local` clone. Clone HEAD
  `6a8df3d1875af0249318662cbf3fed664c6a2317`; no `EXTRACT FAILED`.
  - `fresh-gate.sh` sha256 `40a5b232a5ac2c0cd1629ab6f7aa24396e1a6379d36db536a96a84ba35404899`.
  - `git-env.sh` sha256 `8a784782b42b094ff82e5ad1b497feadab49e2a2f05328d765ae5eca0b073977`.
- **Command.** `systemd-run --user --scope --quiet -p CPUWeight=10000 --`
  over `PATH=$HOME/.cargo/bin:$PATH
  CARGO_TARGET_DIR=~/.cache/nv3-target/gate-C-2e bash "$fg/fresh-gate.sh"
  74d589276bd2246ddfcc2a58a8ceca19d632658e`, from `~/Workspace/neutron-v3`.
  It ran as a background task (13:50:43Z to 14:05:00Z), which the gate
  waited for. stdout and stderr were captured to files.
- **`fresh-gate:` lines.**
  - `fresh-gate: commit 74d589276bd2246ddfcc2a58a8ceca19d632658e`
  - `fresh-gate: base 6a8df3d1875af0249318662cbf3fed664c6a2317`
  - `fresh-gate: checks passed (5155 files hashed in 1.58 s)`
  - `fresh-gate: 2 file(s) matched through their eol conversion`
- **Steps.** Each of these is `EXIT=0`:
  - test;
  - clippy;
  - fmt;
  - deny (`advisories ok, bans ok, licenses ok, sources ok`);
  - wasm32;
  - core-paths-selftest;
  - api-surface (`29 file(s) clean`).

  enforcement-tests: `SKIPPED (no scripts/ or tools/ change)`.
- **Result.** stderr empty, exit 0. The literal last line is
  `GATE EXIT=0`. `$fg` was removed.
- **Host smoke.** The card has no `## Host smoke` section, and no line of it
  starts a container. The gate's PG 17.11 observations went through nbench's
  `bin/nb-podman`, which wraps podman alone; there was no relay. Nothing in
  the card's code calls `systemd-run` or a bus.

## Runner log, scope, base, merge
- **Runner log** (`runlogs/C-2e.out`).
  - Attempt 1 (opencode, GLM 5.4 max): Acceptance lines 1–9 PASS; line 10
    is DEFERRED to this gate.
  - Summary: `"pass": true, "attempts": 1, "scope": "ok"`.
  - The ledger shows an earlier run (`d456a2d9…`) that ended at the base
    with no commit: QUEUE's relaunch `--keep` after the quota reset. The
    worker resumed that run's uncommitted work and redid Work 0 on a
    pristine extract (RESULT).
- **Interim Acceptance rule (TOOL-LISTLINE-1-F2).** No Acceptance line takes
  `cargo test`'s stdout through a substitution, a pipe or a redirect.
  Lines 2 and 3 run `cargo test` plainly, so the runner's no-tests-ran rule
  reads their libtest summaries. No line is weak.
- **Scope.** `git diff --stat nucleus/v3-scaffold...74d58927` lists the 12
  Touch-only files and nothing else, and no protected path.
  - The test files lose only the three `bind_types.rs` module-doc lines
    that the card's Old block replaces.
  - No row, pair, floor or assertion is removed or changed (Limit 5).
- **Base.**
  - The base is `5dda0a2f`, C-2d's merge. The scaffold has since moved to
    `6a8df3d1` (A-1a-B-F2, TOOL-LISTLINE-1, A-3c-C-D, A-4a-D), and
    `git diff 5dda0a2f 6a8df3d1` touches none of the crate,
    `docs/C-2-binder.md` or `verdicts/C-2d.md`.
  - The doc is draft 3: the date-normalised sha256 is `4551133d…dab4f4`.
- **Trial merge.** `git merge-tree --write-tree` is clean, tree
  `5635008a3e4683c6ddb00c1e191bef5d5f6a3261`. On that tree, the scaffold's
  newer API-surface lint (A-1a-B-F2's xtask) gives `api-surface: 29 file(s)
  clean`, rc 0.
- **Pristine.** `cargo test -q -p nucleus-sql` on a `git archive` extract of
  the tip prints 13 `test result: ok` lines, before the mutants and again
  after them. The worker's worktree is clean at the tip.

## The card as a card (faithfulness)
- **C-2d-F1 to C-2d-F3 are stated faithfully.**
  - All 52 lines the card quotes from verdict C-2d are verbatim, with the
    line breaks joined: Found (C-2d-F1), its follow-up text, F2, and F3
    with "Found, not privilege". The verdict file is byte-identical on
    `73fb3fb6`, `5dda0a2f` and `6a8df3d1`.
  - The QUEUE rows C-2d-F1 to C-2d-F3 are quoted verbatim.
  - The cited C-2d gate evidence matches its hashes:
    - `pg/g2d.out` `ecc186f1…93ca`;
    - `pg/g2d2.out` `38c1dbe7…81c5`;
    - `probe/tip.out` `900517fd…66d1`;
    - `scripts/gate_mutants_c2d.py` `0323aefc…6851`.
  - Its outcomes are as cited. L2, L4, L9, L10, L11 and L13 give XX000.
    L3 and L15 give 0A000 with the DETAIL and HINT. V2, V3 and V8 are
    denied, and V10ctl runs.
  - The six routes are L2, L3, L4, L11, L13 and L15.
- **Where the card is wrong.**
  - (a) Work 1 rule 3 keeps "a typed NULL takes the typmod, as at the base"
    for an array target, which nobody observed. 17.11 denies it
    (§ Security hunt, S1).
  - (b) T-4 and Limit 6 class an unknown input to a typmod'd common type
    as an over-record only. Its NULL form under-records, and its literal
    form is a wrong result (S2).
  - (c) D-2's "every element is of one type and one typmod" does not say
    whether before or after coercion. Read after this crate's coercion, it
    gives `ARRAY[v, NULL]` typmod 7, where 17.11 gives −1 (S2).
  - These three go to C-2e-F1. They were not the worker's to settle: the
    worker followed the card.
  - Smaller points are NIT-1 to NIT-3.

## Rulings (open points T-1 to T-12; the worker's judgment calls)
- **T-1.** As for C-2a to C-2d: the next plan card records C-2e.
- **T-2. Upheld.**
  - The typmod was lost in `resolve_data_type`, one step before
    `same_type`. Mutant 2 dies, and the base probe shows the bare target.
  - One `LengthCoercion` over the array value, instead of the verdict's
    "e.g." `ArrayElement`, records the same function. Rule g reads it
    unchanged. `Head::LengthCoercion`'s doc now says C-3 and C-4 apply it
    per element.
  - The two companion rules hold on 17.11:
    - an `ARRAY[…]` carries its elements' typmod (V10ctl runs);
    - `x::T[]` carries none (e14 is denied).
  - The exception is the unknown element: C-2e-F1 (b).
- **T-3 (the orchestrator's ruling) is confirmed.**
  - Rule 5 creates no false denial: it removes j1–j3's.
  - It hides no real one. PG17's `coerce_to_common_type` calls
    `coerce_type` with typmod −1, so 17.11 never makes a length call there
    for rule 5 to hide.
  - Mutants 6 and O13 die.
- **T-4. Re-classed, tier R, into C-2e-F1.**
  - The literal form, `SELECT COALESCE(NULL::varchar(3), 'abcdef')` and
    its CASE and UNION ALL forms, binds a varchar length node with
    `explicit` false. By §3.4 that node fails with 22001 when C-4
    evaluates it. 17.11 returns `abcdef` (`g2e4.out` Q3–Q5).
  - The NULL form hides a call 17.11 makes (S2).
- **T-5. Upheld for this merge.**
  - Both refusals are §4's 0A000, never a panic and never a silent bind.
  - The VALUES form cannot run on 17.11 (XX000 at execution).
  - The parenthesized form, which 17.11 binds through `insertSelectOptions`,
    is refused rather than bound by a rule the slice lacks. G8 (an outer
    aggregate in a VALUES ORDER BY inside a scalar subquery, which runs on
    17.11) is refused the same way.
  - The doc goes to C-2-SPEC-3-F2. Binding the parenthesized form as 17.11
    does goes to C-2e-F3.
- **T-6 and T-7. Accepted for this merge, but not as the final outcome.**
  - They are errors only: no crash, and a statement that does not bind is
    never checked.
  - They are wrong outcomes against §2.6 for forms inside the slice, so
    they go to C-2e-F3.
- **T-8.** Agreed: a limit of the pinned parser, not a pair.
- **T-9.**
  - (a) is a wrong answer, observed (`g2e5.out` R1–R3): C-2e-F4.
  - (b) is a privilege and data hole: C-2e-F2, tier R.
  - (c) and (d) are messages: C-2-SPEC-3-F3, next to `format_type`'s
    array typmod.
- **T-10, T-11 and T-12.** Agreed.
- **The worker's deferred refusal (`OrderRefusal.met`). Upheld.**
  - It matches 17.11 better than the drafter's reference. 17.11 gives
    42703 for `… ORDER BY count(*) + zz` over a set operation, a VALUES
    list and a parenthesized query, and for `zz + count(*)` (`g2e.out`
    W1–W4). The worker read this from the sources; the gate observed it.
  - An unplaced aggregate cannot escape: `failure` refuses every item that
    has `met` set. O7 (`met` never set) dies.
  - One cost: a nested aggregate under the refusal gives the body's 0A000
    where 17.11 gives 42803 (G1–G3). It goes to C-2e-F3.
- **The worker's four rows beyond Work 5 hold.** m8, and the three
  own-fault-first rows that 17.11 now confirms (W1–W3).

## Code review (sweep over every changed function)
- **`resolve_data_type`, the array arm.** It takes the element's typmod and
  WARNINGs (D-1). Mutants 2 and O8 die.
- **`bind_array`.**
  - The typmod is read off the coerced elements (D-2). It is right when no
    element is unknown.
  - An unknown NULL element carries the common type's typmod from C-2a's
    coercion, so the array inherits a typmod 17.11 never gives (C-2e-F1
    (b)).
  - The "else −1" branch has no row: O5 survives every test binary. Under
    O5, `SELECT ARRAY[v, tx::varchar]::varchar(3)[] FROM tv` would pass;
    17.11 denies it (`g2e2.out` A1) (C-2e-F1 (c)).
- **`coerce`, the one-element branch.** An array of no typmod, then the
  typmod step (rule 4). Mutants 4 and O10 die. The branch itself is not
  17.11's (C-2e-F4, pre-existing).
- **`same_type`.**
  - The element's same-type row and its flag are right. Mutants 1, 5 and
    O11 die.
  - The typed-NULL shortcut still applies to an array target (C-2e-F1 (a)),
    as does `coerce`'s unknown-NULL arm.
- **`common_type`.** Step 1 is right; mutants 6 and O13 die. The last step
  is unchanged (C-2e-F1 (b)).
- **`coerce_subquery_output`.** One `set_outputs` call feeds the three
  lists. Mutants 7, 8 and O14 die.
- **`bind_output_order`.**
  - It reads the body through parentheses (O3 dies).
  - Two outputs of one name give 42702 (O4 dies).
  - The refusal is set for the item and restored after it; mutants 10, O1,
    O2 and O7 die.
  - The expression's own faults come first, as on 17.11 (W1–W4).
- **`bind_set_expr`, the leftmost call.** Mutants 11, O6 and O15 die.
- **`bind_query`.** It saves, clears and restores the refusal with no early
  return in between, so no error path leaves it set (O1 dies).
- **`find_bare`, `find_named`, `find_relation`.**
  - With no level open, none indexes `levels`; mutant 12 dies.
  - `find_relation` still checks USAGE first, as 17.11 does (`g2e2.out`
    U1–U3), but no row checks it (O12 survives: NIT-5).
- **`bind_function`, the aggregate arm.** It reaches the level through
  `get_mut`, and with none it returns the binder's unreachable
  `NoStatement(usize::MAX)`, never an index. No statement the gate tried
  reaches it. Mutant 9 shows its XX000.
- **`Binder::bind`.** The field starts at `None`.
- **`BindError::SetOperationOrderBy` and `parts`.** The SQLSTATE, message,
  DETAIL and HINT are byte-exact with 17.11 (L3, L15). O9 dies.
- **Code rules.**
  - No `unsafe`, and no non-test `unwrap`, `expect` or `panic!` (diff scan).
  - The new variant and the `pub(crate)` items have docs.
  - clippy and fmt are clean (gate steps).
- **The card's Old/New blocks.** Each of the 23 New blocks is in place
  once, and each Old block is gone or contained in its New. Three of them
  match only by content (NIT-2).
- **Remaining `levels[…]` indexes.** `mod.rs` `add_item` and
  `register_name`; `query.rs` 987, 999, 1000, 1170 and 2046; `dml.rs`
  341–344. Each sits behind a `push_level` or inside a range over the open
  levels.

## Security hunt
**Method.**
- **PG 17.11.** The gate ran its own observations in the pinned image
  (`postgres@sha256:2d2b8998…9e3`, `PostgreSQL 17.11 (Debian
  17.11-1.pgdg13+2)`), through `bench/nbench/bin/nb-podman run --rm
  --network=none --user postgres`, on a throwaway initdb with the §6
  tables and roles. Each file was run by `run.sh` `13d6d0a9…efe3b`. The
  files are in `~/.cache/nv3-review/gate-C-2e/pg/`:

  | Script | sha256 | Output | sha256 |
  |---|---|---|---|
  | `g2e.sql` | `58128b9c…` | `g2e.out` | `524aec27…` |
  | `g2e2.sql` | `0b9bcf38…` | `g2e2.out` | `cc473091…` |
  | `g2e3.sql` | `6501536b…` | `g2e3.out` | `37e45ad1…` |
  | `g2e4.sql` | `5233cb72…` | `g2e4.out` | `8c519a63…` |
  | `g2e5.sql` | `584e2b11…` | `g2e5.out` | `37939a68…` |

- **The crate.** Four scratch probes, never committed, ran on `git archive`
  extracts of the tip and the base, each statement isolated with
  `catch_unwind`. They are `probe/zz_gate_c2e_probe{,2,3,4}.rs`, with
  output in `tip*.out` and `base*.out`.
- **The roles.** As `r2` (SELECT on every table of `public`), with the
  revokes named below, unless a role is named.

**Closed by this card.** The base passes each of these; 17.11 and the tip
deny each. Besides the card's own rows (all re-run on the tip):
- **GROUP BY:** S40 `SELECT 1 FROM tv GROUP BY ARRAY[v]::varchar(2)[]`.
- **HAVING:** S41.
- **ANY over a typed constant:** S43 `v = ANY ('{abc}'::varchar(2)[])`.
- **ALL:** S44.
- **A CASE result:** S45.
- **A UNION arm:** S46.
- **A double cast:** S47.
- **JOIN ON:** S49.
- **An aggregate argument:** S51 `count(ARRAY[v]::varchar(2)[])`.
- **CAST of a constant:** S54.
- **COALESCE:** S60.
- **A LIMIT subquery:** S62.
- **numeric:** N1 `ARRAY[i]::numeric(3,1)[]`.
- **time and timestamptz:** T30–T33 (`time(0)[]` and `timestamptz(0)[]`,
  each over an ARRAY and over a typed constant, with that function
  revoked).
- **A UNION arm of a NULL of another typmod:** H15
  `… UNION SELECT NULL::varchar`.

**Still open.** Each statement below is denied on 17.11 and passes the
tip's `check`, and the base's.
- **S1. A typed NULL to a typmod'd array (C-2d-F1's class) → C-2e-F1 (a).**
  - With varchar revoked:
    - H23 `SELECT NULL::varchar(2)[]`;
    - H24 `SELECT CAST(NULL AS varchar(3)[])`;
    - H25 `SELECT 1 FROM tv WHERE NULL::varchar(2)[] IS NULL`;
    - H28 `SELECT NULL::varchar[]::varchar(2)[]`.
  - With `numeric(numeric, integer)` revoked: N2 `SELECT
    NULL::numeric(3,1)[]`.
  - For a `varchar(2)[]` column, as a role with INSERT and UPDATE on it:
    `INSERT INTO ta VALUES (NULL)` and `UPDATE ta SET a = NULL`
    (`g2e3.out` Z1, Z2). The double has no such column; C-5's catalog
    will.
  - **Why 17.11 denies.** It builds an `ArrayCoerceExpr` over the NULL
    constant. Folding it initialises the element expression, which checks
    EXECUTE.
  - **The scalar form needs nothing.** `SELECT NULL::varchar(2)` runs on
    both (H27): 17.11 folds a strict call with a NULL argument before any
    check.
  - **Here.** `coerce`'s unknown-NULL arm and `same_type`'s typed-NULL
    shortcut give a typed NULL of the target typmod and no node.
- **S2. A NULL or unknown input to a common type → C-2e-F1 (b).**
  - **Varchar revoked, scalar:**
    - H01 `SELECT (CASE WHEN v = 'a' THEN v END)::varchar(3) FROM tv`;
    - H02 (… `ELSE NULL`);
    - H03 `SELECT x::varchar(3) FROM (SELECT v AS x FROM tv UNION SELECT NULL) s`;
    - H06 (a VALUES with a NULL row);
    - H08 `GREATEST(v, NULL)::varchar(3)`;
    - H11 (UNION ALL);
    - H20 (the CASE form in WHERE);
    - H21 (INTERSECT);
    - HI1–HI3, the same as INSERT and UPDATE assignments to `tv.v`, as
      `r2` with INSERT and UPDATE on `tv`.
  - **Varchar revoked, array:**
    - H04 `SELECT x::varchar(3)[] FROM (SELECT ARRAY[v, NULL] AS x FROM tv) s`;
    - H05 `SELECT (SELECT ARRAY[v, NULL] FROM tv LIMIT 1)::varchar(3)[]`;
    - H12;
    - H13.
  - **numeric revoked:** N3.
  - **Cause.**
    - `common_type`'s last step gives the typmod the known inputs share,
      and the unknown input is then coerced to it. A NULL takes it with no
      node.
    - `bind_values` takes the first row's typmod for the column (H06).
    - 17.11's `select_common_typmod` and `exprTypmod` give −1 whenever an
      input is unknown, because its coerced constant has typmod −1. So the
      outer call stays in its plan.
  - **This card's part.** `bind_array` reads that typmod back (H04, H05).
    `SELECT ARRAY[v, NULL] FROM tv` now reports typmod 7, where 17.11 and
    the base report −1. That is a small regression of the output typmod,
    which nothing reads yet.
  - **The literal face (T-4).** Q3–Q5 of `g2e4.out` (see Rulings, T-4).
  - **Controls, alike on both sides:** H07 (`COALESCE(v, NULL)`, which
    17.11 folds), H09, H10, H14, H16, H22 and A3.
- **S3. INSERT … VALUES with clauses → C-2e-F2.**
  - **As `r6` (INSERT on `t`):** 17.11 gives `permission denied for table t`
    for each of these, and `… for table u` for I09 (`g2e.out`):
    - I01 `INSERT INTO t(a) VALUES (21) ORDER BY (SELECT count(c) FROM t)`;
    - I02 (LIMIT);
    - I03 (OFFSET);
    - I09 `… ORDER BY (SELECT count(*) FROM u)`.
  - **With `int4pl` revoked:** I10 `… ORDER BY 1 + 1` and I11
    `… LIMIT 1 + 1`.
  - **Here.** `dml.rs` binds the rows without the query, so the bound
    statement holds no ORDER BY and no LIMIT (`probe/tip3.out`).
    - `INSERT INTO u(a) VALUES (1), (2) LIMIT 1` would write two rows;
      17.11 writes one (`g2e4.out` Q1, Q2).
    - `… FOR UPDATE` binds, where 17.11 gives 0A000 `FOR UPDATE cannot be
      applied to VALUES` (I07).
    - `… ORDER BY count(*)` binds with no record, where 17.11 gives XX000
      (G12, k3).
  - This is against §4's "No form is accepted and ignored".

**Stricter than 17.11 (§8 O-8's kind), new at this tip.** Each of these runs
on 17.11 and is denied here: S52 (`EXISTS (SELECT ARRAY[v]::varchar(2)[])`),
H26 (`ARRAY[NULL]::varchar(2)[]`) and A4 (`ARRAY[v,
NULL::varchar]::varchar(3)[]`). 17.11 drops the EXISTS target list, or folds
a strict call over a NULL element without a check (NIT-6).

**Ruling.** S1 is C-2d-F1's own class. S2 makes `check` deny less than
17.11, and its literal face is a wrong result. S3 leaves reads and calls
unrecorded and writes rows 17.11 would not. So `check` cannot be relied on
until C-2e-F1 and C-2e-F2 merge. **C-5's EXECUTE and C-6's reuse stay
blocked from calling `privileges::check`.** C-2e-F3 and C-2e-F4 do not hold
the block.

## Panic hunt
- **The tip.** 159 statements (98 + 53 + 5 + 3) bind or fail with an
  error; none panics. They cover:
  - the six routes and their variants;
  - no-level references in VALUES, INSERT, UPDATE and DELETE;
  - huge and negative ORDER BY constants and parameters;
  - nested ORDER BYs and refusals inside subqueries;
  - an outer aggregate in a nested VALUES or set operation.
- **The base** panics on 22 of them (`base.out`, `base2.out`). Four are rows
  of the card's tables (L2, L3, g2, g8). The other 18 are beyond the card's
  36: W2–W4, G1, G3, G9, G13, U1, P13, P23–P25, P28–P30, P39, P42 and P43.
- **The gate's own runs** of mutant 9 show the unreachable arm gives XX000,
  not a panic. Mutant 12 shows the index panic the no-level paths prevent.

## Mutation evidence
- **Runner.** `scripts/gate_mutants_c2e.py` (`f520aeff…`), modelled on the
  C-2d gate's.
  - Each row gets a fresh `git archive 74d58927 nucleus/v2 nucleus/v3`
    extract (`tar -m`), with each anchor checked to occur exactly once.
  - It runs on a copy of a pristine target (built from a tip extract)
    without nucleus-sql's artifacts and without `incremental/`, running
    the named test binaries with `--no-fail-fast`, 6 rows at a time.
  - A row counts only when cargo compiled nucleus-sql from that row's own
    extract (`trusted=True` on every row).
  - Logs are `mut/m*.log`; the summaries are `mut/batch1.out` (`d8f4f28d…`)
    and `mut/batch2.out` (`6929f857…`).
- **The card's twelve.** Each dies on the row the card names, or on another
  named row:
  - 1 ARRAY-LENGTH-COERCION-DROPPED: `t_bind_types`, `t_priv_record`,
    `t_priv_check`.
  - 2 ARRAY-TARGET-TYPMOD-DROPPED: the WARNING row (0 notices), and both
    privilege tests.
  - 3 ARRAY-ELEMENTS-TYPMOD-BLIND: the argument `(1015, -1)` against
    `(1015, 7)`, and both privilege tests.
  - 4 ELEMENT-TO-ARRAY-SKIPS-TYPMOD: all three.
  - 5 ARRAY-LENGTH-EXPLICIT-LOST: the explicit flag.
  - 6 COMMON-TYPE-FIRST-TYPMOD: both privilege tests.
  - 7 SUBQUERY-QUERY-OUTPUTS-STALE: P3e's query list `(23, -1)`.
  - 8 G9: P3e's subquery list `(23, -1)`.
  - 9 ORDER-AGGREGATE-GUARD-REMOVED: L2 gives XX000 `no statement
    18446744073709551615 in the query string`.
  - 10 SET-ORDER-BY-EXPRESSION-BINDS: e62 binds.
  - 11 SET-ORDER-BY-IN-LEFT-ARM: e82's 42803.
  - 12 NO-LEVEL-COLUMN-SOUGHT: the binder panics at `query.rs:1984`, and
    the test dies.
- **The gate's own** (a sweep over every changed function):

  | # | Mutant | What it does | Caught by |
  |---|---|---|---|
  | O1 | ORDER-REFUSAL-KEPT-IN-SUBQUERY | `bind_query` keeps the refusal | e75 is refused |
  | O2 | VALUES-AGGREGATE-AS-SET-OPERATION | — | L2 |
  | O3 | BODY-READ-ONE-PAREN | — | e45 |
  | O4 | ORDER-BY-AMBIGUOUS-NOT-FOUND | — | e65 |
  | O5 | ARRAY-TYPMOD-FIRST-ELEMENT | — | **UNCAUGHT**, every binary |
  | O6 | LEFTMOST-ORDER-ITEMS-NEVER | a lone SELECT loses its ORDER BY | `t_bind_names`, `t_bind_surface`, both privilege tests |
  | O7 | REFUSAL-MET-NOT-SET | — | L2 binds |
  | O8 | ARRAY-NOTICES-DROPPED | — | the WARNING row |
  | O9 | SET-ORDER-DETAIL-HINT-SWAPPED | — | L3 |
  | O10 | ONE-ELEMENT-ARRAY-TYPMOD-GIVEN | — | all three |
  | O11 | ARRAY-ROW-VARCHAR-ONLY | the element's row looked up for `varchar[]` only | all three |
  | O12 | FIND-RELATION-NO-LEVEL-SKIPS-USAGE | — | **UNCAUGHT** |
  | O13 | COMMON-STEP1-TYPMOD-ALWAYS-NONE | — | both privilege tests |
  | O14 | SUBQUERY-QUERY-OUTPUTS-FROM-OLD | — | P3e |
  | O15 | NESTED-SET-OPERATION-LEFT-ARM | — | e82's 42803 (`t_bind_surface`) |
- **Re-applied, all 64 caught on this tip.**
  - Verdict C-2d's card rows 1–15, and its gate's G1–G15 except G9 (whose
    anchor is gone: it is this card's row 8).
  - The C-2c gate's runner rows 1–9, X2, X5 and X7.
  - Verdict C-2b's rows 1–20 and G3–G5.
- **Revert.** Every mutant lived in its own extract, deleted after its run.
  The card worktree was never touched; its `git status` is empty.

## NITs
- **NIT-1 (card Notes).** The recorded sha256 of `verdicts/C-2d.md` is
  `…b01c257f72…`. The file's is
  `21b20b85df6032d9c68b9466b01c251f72c225ca7523638e7af297f20f5b1b9a`: one
  digit differs.
- **NIT-2 (card Work 1 and Work 4).** Three one-line Old/New blocks are
  written at a shallower indent than the code: the comment in
  `same_type`, the `LockNotAllowed` arm and the comment in
  `bind_output_order`. They match only by content.
- **NIT-3 (card Mutation evidence).** Rows 9 and 10 predict failing rows
  from the drafter's immediate return. With the worker's deferred refusal,
  e66 and e67 keep the 0A000 under row 9, and L3, L15 and e46 stay
  refused under row 10. Both mutants die on other named rows.
- **NIT-4 (`bind_array`'s comment).** "PG17's `exprTypmod` reads the
  `ArrayExpr`'s elements, which are the coerced ones" is true of PG17. This
  crate coerces an unknown to the common typmod, so the reading differs
  (C-2e-F1 (b)).
- **NIT-5 (test gap, both outcomes errors).** No pair checks USAGE on a
  three-part reference with no level open; O12 survives. The pair would be:
  as `r1`, `VALUES (ps.x.a)` → 42501 `permission denied for schema ps`,
  as on 17.11 (`g2e2.out` U1). The next card that touches `t_bind_surface`
  adds it (C-2e-F3).
- **NIT-6 (stricter than 17.11).** S52, H26 and A4 are denied here and run
  on 17.11. That is §8 O-8's rule, as e8, A13e and f8 are. The doc names
  them (C-2-SPEC-3-F3).
- **NIT-7 (pre-existing messages).**
  - OFFSET's aggregate failure names LIMIT, where 17.11 names OFFSET
    (G5, G6).
  - `INSERT INTO t(a) VALUES (t.a)` gives 42P01 `missing FROM-clause entry
    for table "t"`. 17.11 gives 42P01 `invalid reference to FROM-clause
    entry for table "t"`, with its DETAIL (P2–P4).
  - An aggregate in `ON CONFLICT … SET b = (VALUES (count(*)::text))`
    names UPDATE, where 17.11 names VALUES (P19).
  - These go with C-2e-F3.

## Follow-ups
- **C-2e-F1 (binder, security and correctness, risk tier R; holds the block
  on `privileges::check` with C-2e-F2; card C-2a's `coerce` and
  `common_type` and this card's `bind_array`).**
  - **(a) A typed NULL to a typmod'd array.** A typed NULL cast or assigned
    to an array type with a typmod gets §3.4's length node, of the element
    type's row, as any other value of the array type.
    - The pairs: S1's statements (H23, H24, H25, H28, N2) as `r2` under
      their revokes → 42501, with their records. The scalar typed NULL
      stays as it is (H27 runs).
  - **(b) The typmod of a common type with an unknown input.** A common
    type's typmod is the one every input shares, counting an unknown input
    as −1, as PG17's `select_common_typmod` and `exprTypmod` read the
    coerced inputs.
    - An unknown input is coerced with no typmod.
    - VALUES takes the typmod over every row, not the first's.
    - `bind_array` follows the same rule.
    - The pairs: S2's statements → 42501. T-4's literal forms bind with no
      length node and an output typmod of −1 (17.11 returns `abcdef`,
      `g2e4.out` Q3–Q5). `SELECT ARRAY[v, NULL] FROM tv` has typmod −1.
    - Existing rows that assert a common typmod over an unknown input must
      be checked against 17.11 first. A row that would have to change is
      the card's ESCALATE.
  - **(c) Pin D-2's "else −1" branch.**
    - A `t_bind_types` row: `SELECT ARRAY[v, tx::varchar] FROM tv` →
      typmod −1.
    - A `t_priv_check` pair: `SELECT ARRAY[v, tx::varchar]::varchar(3)[]
      FROM tv` as `r2` → `varchar` denied (17.11 A1), with A2's derived
      form.
    - O5 must die.
  - **Mutants.** TYPED-NULL-ARRAY-NO-NODE, COMMON-TYPMOD-KNOWN-ONLY,
    VALUES-TYPMOD-FIRST-ROW, and O5.
  - **The doc** goes to C-2-SPEC-3-F3.
- **C-2e-F2 (binder DML, security and data, risk tier R; holds the block
  with C-2e-F1; `src/bind/dml.rs`; T-9(b)).**
  - **The fault.** INSERT's VALUES source drops the ORDER BY, LIMIT,
    OFFSET and locking clauses written on it. Nothing they read or call is
    recorded, and the rows they would remove are written.
  - **The fix.** Bind such a source as PG17's `transformInsertStmt` does:
    `isGeneralSelect` makes a VALUES with ORDER BY, LIMIT, OFFSET, a
    locking clause or WITH a general query, its clauses bound and recorded.
    Until then, refuse it with §4's 0A000.
  - **The pairs.**
    - I01–I03 and I09 as `r6` → 42501 (table `t`, table `u`).
    - I10 and I11 with `int4pl` revoked → 42501.
    - `INSERT INTO u(a) VALUES (1), (2) LIMIT 1`: one row, its LIMIT bound
      (`g2e4.out` Q1, Q2).
    - I07 → 0A000 `FOR UPDATE cannot be applied to VALUES`.
    - `… ORDER BY count(*)` → C-2e's VALUES refusal or 17.11's outcome,
      whichever the doc names.
  - **A mutant.** VALUES-SOURCE-CLAUSES-DROPPED.
- **C-2e-F3 (binder, not privilege; must merge before C-8's G3 differential;
  `bind_output_order` and its neighbours; T-6, T-7).**
  - **The rule.** The ORDER BY of a body that is not one SELECT ends as
    17.11 ends it. The expressions see the names 17.11 gives them, and a
    clause over a parenthesized query goes to its SELECT, a second one
    being 42601.
  - **The rows, with 17.11's outcomes from `g2d2.out`, the drafter's
    `c2e*.out` and the gate's `g2e*.out`:**
    - g8 and g10: the set operation's 0A000; here 42703.
    - e72, P17 and P42: these run or give XX000 on 17.11; here 42703.
    - e42, G9, G10 and P43: these run or give 42803 on 17.11; here 42703
      or 42P01.
    - e50, e83, e84 and P15: 42601 `multiple ORDER BY clauses not
      allowed`; here a refusal or a bind.
    - G1–G3: 42803 `aggregate function calls cannot be nested`; here the
      body's 0A000.
    - P7 and P8: 42601 `non-integer constant in ORDER BY`; here a bind or
      0A000.
    - P9: 42P10 `ORDER BY position -1 is not in select list`; here a bind.
  - **Also.** NIT-5's USAGE pair and NIT-7's three messages.
  - **Mutants** for the namespace and for the nested-aggregate order.
- **C-2e-F4 (binder, correctness, not privilege; pre-existing, card C-2a's
  `coerce`; must merge before the binder serves client statements, C-5;
  T-9(a)).**
  - **The fault.** `x::T[]`, where T[] is the array of x's own type, builds
    a one-element array. 17.11 converts a string by I/O, so a text holding
    `{a,b}` becomes `{a,b}` (`g2e5.out` R1, R2), and it refuses any other
    type with 42846 `cannot cast type integer to integer[]` (R3, g1).
  - The typmod step of this card's rule 4 stays on the I/O node, so the
    e13 and e14 pairs hold.
  - **The pairs.** R1–R3 and k1, plus card C-2a's `1::integer[]` row,
    which changes (the follow-up card's ESCALATE to rule on).
- **C-2-SPEC-3-F2 (existing; add).**
  - The ORDER BY of a body that is not one SELECT:
    - the set operation's 0A000 with its DETAIL and HINT for any
      expression;
    - its own faults first (17.11 W1–W4);
    - T-5's two refusals of ours;
    - the outcomes C-2e-F3 settles.
- **C-2-SPEC-3-F3 (existing; add).**
  - §3.1 and §3.4:
    - an array type's typmod is its element's, with its WARNINGs
      (`typenameTypeIdAndMod`);
    - its length coercion is the element type's same-type row's function,
      per element;
    - a typed NULL cast or assigned to a typmod'd array gets it (S1), and a
      scalar one does not need it (H27).
  - §3.6: a common type's typmod (rule 5 and C-2e-F1 (b)); an `ARRAY[…]`'s
    typmod.
  - §5.2: the pairs of Work 1's tables.
  - Beside §8 O-8: e8, A13e, f8, S52, H26, A4.
  - T-9(c) and (d)'s messages.

## Delivery
- **C-2d-F1: delivered for every statement the verdict and the card name.**
  - Every row of Work 1's two tables binds, records and checks as the card
    says. The gate re-ran A13, V2, V10ctl, e13, e14 and j1 on the base and
    the tip itself.
  - Mutant ARRAY-LENGTH-COERCION-DROPPED dies.
  - The class is not closed: S1 and S2 go to C-2e-F1, and the block passes
    to it.
- **C-2d-F2: delivered.** P3e, R1, A5–A9, A28, A19 and C1 have three equal
  lists (`numeric`). The gate re-ran P3e and A19 on the base (query list
  `integer` and `numeric(5,2)`) and on the tip (`numeric`). G9 dies.
- **C-2d-F3: delivered.**
  - L2, L4, L11 and L13 give the VALUES refusal; L3 and L15 give the set
    operation's 0A000, byte-exact with 17.11.
  - Each of Work 4's rows is as its table says. The gate re-ran L2, L3, L9,
    g2 and g8 on both sides.
  - No panic is reachable in the 159 statements the gate tried.
- **C-5 / C-6: still blocked.** No card may call `privileges::check` until
  C-2e-F1 and C-2e-F2 merge.
