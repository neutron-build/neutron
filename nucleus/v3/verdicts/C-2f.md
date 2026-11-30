Card: C-2f
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: claude-code review subagent session b916a6d1-066b-4d32-9c87-3e65a3d94eec (third session of this gate; it resumed two sessions that stopped before a verdict, the first for memory, the second at a usage limit), T3 delegated task (C-2f P gate, risk tier R, effort max), parent thread 45584af2-e651-490e-862c-3402320cffa3
Date: 2026-11-30
Gate-exit: GATE EXIT=0
Commit: efd7c92d648645cd598843c517041fa21f59eeb6
Mutants: 01-TYPED-NULL-ARRAY-NO-NODE -> t_bind_types+t_priv_check+t_priv_record, 02-COMMON-TYPMOD-KNOWN-ONLY -> t_bind_common+t_bind_types+t_priv_check+t_priv_record, 03-VALUES-TYPMOD-FIRST-ROW -> t_bind_common+t_priv_check+t_priv_record, 04-O5-ARRAY-TYPMOD-FIRST-ELEMENT -> t_bind_types+t_priv_check+t_priv_record, 05-CASE-IMPLICIT-ELSE-IGNORED -> t_bind_common+t_priv_check+t_priv_record, 06-COMMON-TYPMOD-OTHER-TYPE-KEPT -> t_bind_common, 07-VALUES-SOURCE-CLAUSES-DROPPED -> t_bind_surface+t_priv_check+t_priv_record, 08-VALUES-LOCK-ACCEPTED -> t_bind_surface, 09-GENERAL-VALUES-DEFAULT-BOUND -> t_bind_surface, 10-ELEMENT-TO-ARRAY-KEPT -> t_bind_types, 11-SET-ORDER-NAMES-HIDDEN -> t_bind_surface, 12-PAREN-ORDER-NOT-MOVED -> t_bind_surface+t_priv_check, 13-NESTED-AGGREGATE-AFTER-REFUSAL -> t_bind_surface, 14-ORDER-CONSTANT-ANY-WIDTH -> t_bind_surface, 15-OFFSET-NAMED-LIMIT -> t_bind_surface, 16-AGG-SUBQUERY-LEVELS-COUNTED -> t_bind_surface+t_priv_record, 17-O12-FIND-RELATION-NO-LEVEL-SKIPS-USAGE -> t_bind_surface, 18-INSERT-TARGET-MISSING -> t_bind_surface, G1-UNKNOWN-NULL-TAKES-TARGET-TYPMOD -> t_bind_types+t_priv_check+t_priv_record, G2-OUTPUTS-SHADOW-INNER-COLUMNS -> UNCAUGHT, G3-PLAIN-VALUES-IGNORES-LIMIT-OFFSET -> t_bind_surface+t_priv_check+t_priv_record, G4-PUSHED-ORDER-DROPPED-FOR-INNER -> t_bind_surface, G5-CHECK-LOCK-OWN-EVERYWHERE -> t_bind_surface, G6-PLAIN-VALUES-IGNORES-FETCH -> t_bind_surface, G7-REFUSAL-IN-AGGREGATE-LEAKS -> UNCAUGHT, H1-PAREN-VALUES-LOCK-ACCEPTED -> UNCAUGHT, H2-ORDER-MINUS-BEFORE-PARSE -> t_bind_surface, H3-VALUES-SOURCE-LOCK-ROW-PATH -> t_bind_surface, H4-VALUES-SOURCE-ORDER-ROW-PATH -> t_bind_surface+t_priv_check+t_priv_record, J1-BARE-OUTPUT-COLUMN-IGNORED -> UNCAUGHT, J2-ARRAY-ASSIGNMENT-NULL-SHORTCUT -> UNCAUGHT, J3-GENERAL-VALUES-NO-BARRIER -> UNCAUGHT
Followups: C-2f-F1, C-2f-F2, C-2f-F3, C-2f-F4, C-2f-F5

## Summary
The card's work is correct as the card states it, and the fresh-gate run
is green (`GATE EXIT=0`). No privilege regression was found: every
statement that 17.11 denies and `check` passes does so at the base too. One
defect is in the card's own new code, C-2f-F3, and it is not a privilege
one.
- **C-2e-F1 is delivered for the forms the card names.**
  - A typed NULL cast to a typmod'd array gets the element's length node
    (H23–H25, H28, N2 denied; H27 runs).
  - A common type's typmod is `select_common_typmod`'s over the coerced
    inputs. That covers CASE's implicit ELSE, VALUES over every row, and
    `ARRAY[…]` (H01–H21, HI1–HI3, N3, A1, A2 denied; T-4's literals bind
    with typmod −1).
  - O5 dies.
- **C-2e-F2 is delivered as D-5 to D-7 say.** An INSERT's VALUES source
  with a clause is a general query whose clauses are bound and recorded
  (I01–I03, I09–I11 denied; Q1, Q2, F02, F03, F08 bound). A query's own lock
  over VALUES is 0A000, through parentheses too, and L02 and the `placed`
  rows bind. DEFAULT in a general VALUES is 42601.
- **C-2e-F3, C-2e-F4 and N-1 are delivered.** Every row of Tables 4–6
  holds.
- **The card gate's fixes hold.** The `own` flag of `check_lock` holds
  (G5 dies; L02 and Z04/Z05's forms bind). `ORDER BY -2147483648` is 42601
  (Y04; H2 dies). Y01 is denied and Y02 runs.
- **Mutants.** All 18 card mutants die. Of the gate's 14, 8 die. The six
  survivors (G2, G7, H1, J1, J2, J3) are real behaviour changes that no
  committed row pins; C-2f-F1 (b) and C-2f-F2 give the rows, each observed
  on 17.11.

**C-5 and C-6 stay blocked. The block on `privileges::check` is not
lifted** (the card's own Blocks line, verdict C-2e). The gate's hunt found
one more class of statement that PG 17.11 denies and this tip's `check`
passes, in S2's and S3's statement types. It passes at the base too, so it
is no regression.
- **The class.** An INSERT source whose leaf is a typed or unknown NULL,
  assigned to a typmod'd column: the source is a general VALUES (W01, W02,
  W07, W08, W12, W14) or an INSERT … SELECT that PG's planner cannot pull up
  (W05, W13, V01, V02).
- **The cause.** `coerce_query_to_columns` coerces the target column into
  each leaf, where D-1's scalar shortcut builds no node. PG 17.11 coerces
  the subquery's output and checks the length function.
- **C-2f-F1** (tier R) holds the block with card C-2g.

## Gate run
- **Reused from this gate's first session** (the brief: "already run";
  `~/.cache/nv3-review/gate-C-2f/fresh-gate.{out,err,rc}`). It is the
  scaffold's `fresh-gate.sh` on the full commit id:
  - `fresh-gate: commit efd7c92d648645cd598843c517041fa21f59eeb6`
  - `fresh-gate: base 17c8758cfdac2f1a09ddd67223b31af0ca370dec`
  - `fresh-gate: checks passed (5159 files hashed in 2.43 s)`
  - `fresh-gate: 2 file(s) matched through their eol conversion`
  - the steps test, clippy, fmt, deny, wasm32, core-paths-selftest,
    api-surface-selftest and api-surface each `EXIT=0`, and
    enforcement-tests `SKIPPED (no scripts/ or tools/ change)`;
  - `fresh-gate.err` empty, rc 0, literal last line `GATE EXIT=0`.
- It is the card's only full `gate.sh` run (fast track). Nothing was
  re-run.

## Runner log, scope, base, merge
- **The branch.** `card/v3-C-2f` at efd7c92d, three commits on the base
  f8ae9660 (8ded12ed, fa495edc, efd7c92d). The worker's worktree is clean.
- **Scope.** `git diff nucleus/v3-scaffold...card/v3-C-2f --stat` shows
  13 files, each in Touch only (`bind/name.rs` untouched). No protected
  path is touched, and `src/priv.rs` is unchanged (D-12).
- **Acceptance line 6, line 7's scope part and line 8** were re-run by the
  gate on a `git archive` of the tip and print their `ok:` lines. No `unsafe` (the crate forbids it), and
  no `unwrap`, `expect` or `panic!` in `src/`. Lines 2 and 3 take no cargo
  stdout, so the Interim Acceptance rule is met.
- **The trial merge** with the current scaffold 17c8758c
  (`git merge-tree --write-tree`) is clean (tree 19d111e8). Neither the
  crate nor `docs/C-2-binder.md` changed on the scaffold since f8ae9660.
- **The worker's RESULT** (`cards/logs/C-2f.attempt2.jsonl`) reports
  Acceptance 1–8 passing, line 9 as RUNNER, and all 18 mutants caught. It
  also reports four ESCALATE points, ruled below.

## The card as a card (faithfulness)
- **Every row of Tables 1–6 is present** in the test its table names,
  except I04. RESULT reports it, and one difference from the card's "At
  the base" column:
  - **I04** is not a row. The pin's parser takes only a literal as FETCH's
    count, so the statement is 42601 before the binder, at the base too
    (the gate's probe S3m).
  - **F05** is a row, but was 42601 at the base already; the card said
    "binds".
- **Work 7's "Rows that change" are made exactly**, read off the test
  diff. The removed lines are only those rows and the Limit 8 sites
  (amendment 10):
  - `1::integer[]` is split into the 42846 row and the `'{1}'` row;
  - k1 becomes `First::Io`;
  - e50 and e84 become 42601, e39 becomes 42803, and e38, e44 and e40 bind;
  - the comment above the parenthesized rows, and the `priv_record`
    comment.
- **The 15 card-gate amendments are in the card as launched**, and the work
  follows each.

## Rulings (the worker's ESCALATE points, the card's open points)
- **ESCALATE 1 (I04): accepted, not a row.** A statement that does not
  parse is never bound or checked, so no privilege is exposed. It is a
  parser-surface item: C-2f-F5 (e).
- **ESCALATE 2 (G01's third `tv` entry): accepted.**
  - The row asserts the record the code gives. The middle entry (SELECT
    {}) is an orphan of C-2a's double binding of an aggregate's arguments.
  - It is implied by the third entry (the same relation, with columns), so
    no outcome of `check` changes.
  - C-2f-F4 removes it, with that row's change as its Limit 5 exception.
- **ESCALATE 3 (pre-existing): confirmed on 17.11 where marked.**
  - (a) `INSERT INTO t(a) VALUES (a)` binds the target's column; 17.11
    gives 42703 with DETAIL (`gf.out` X01).
  - (b) `… RETURNING t.a` is 42P01 here; 17.11 runs it (X02).
  - (c) `SELECT (VALUES (1))` is the pin's shape.
  - (a)–(c) go to C-2f-F5.
  - (d) `'abc'` and NULL as ORDER BY keys bind here; 17.11 gives 42601
    (X03, X09). They belong to draft 4's implementing card (see the
    draft-4 conflicts).
  - (e) `((… ORDER BY 1)) ORDER BY 1` is 42601 by D-9 (a), as on 17.11:
    right.
- **ESCALATE 4 (no 17.11 run possible in the runner): accepted.** The
  card's and the gates' observations cover every row.
- **T-2 (H07, H09).** Accepted as §8 O-8's kind. Draft 4 names both in O-8.
- **T-3 (L04's DETAIL).** Draft 4 gives the DETAIL (see below).
- **T-4 (L07 keeps the VALUES refusal).** Draft 4 agrees.
- **T-5 and T-6.** Draft 4 rules them (see below).
- **T-7.** Already queued as C-2f-T7. Probe N1k reproduces it (42803 here;
  17.11 runs it, card gate Z01).

## Code review (sweep over every changed function)
- **`coerce`.**
  - The unknown NULL becomes a typed NULL of the bare type, then goes
    through `same_type` (D-1).
  - Both one-element branches are gone (D-8). `1::int8[]`,
    `n::numeric[]`, `i::text[]` and `NULL::int4::int4[]` give 42846 and
    `tx::text[]` an I/O cast (probe F4a–F4j).
- **`can_coerce`.** Matches. **`same_type`.** The shortcut applies to
  scalar targets only.
- **`common_type`.** Step 1 is unchanged. The last step gives −1 whenever an
  input's OID differs, as `select_common_typmod` over coerced inputs does.
- **`bind_case`, `bind_set_leaf`, `bind_array`.** Match D-3, D-4 and D-2.
- **`bind_values`, `bind_insert`, `plain_values`.**
  - DEFAULT is refused (probes S3t, S3v, S3w).
  - `plain_values` reads WITH, ORDER BY, `limit_clause`, FETCH and locks.
  - `insert_target` is set and cleared around the source only.
- **`check_lock`, `lock_subquery`.** `own` is true only for a query's own
  clause.
- **`bind_query_with` and `bind_query_inner`.** The pushed ORDER BY goes to
  the innermost query, and a second ORDER BY is 42601. The refusal and
  `resolve_unknowns` are saved and restored. OFFSET binds in
  `Clause::Offset`.
- **`bind_output_order`.**
  - The outputs level is pushed, and popped before any `?`.
  - The refusal is restored on every path.
  - `number_position` tests the literal before the minus.
  - Positions are `i64` and are range-checked by `try_from`.
- **`bind_function`'s aggregate arm.**
  - The refusal path binds the arguments again under `in_aggregate`, so a
    nested aggregate is 42803 first (G1–G3).
  - D-11's `<= written` filter drops a subquery's own levels.
  - The `values` keyword binds `(VALUES (x))` in `Clause::Values` (P19).
    `SELECT "values"(1)` still gives 42883.
- **`aggregate_place`.** `Offset` gives `OFFSET`.
- **`find_bare`, `find_named`, `find_relation`.**
  - Outputs are read only at the ORDER BY's own level.
  - USAGE is still checked before the target test (mutant 17 dies).
- **`bind_select_item` and `check_ungrouped`.** They read `rte` with
  `.get`, since an output reference has `rte usize::MAX`. Every other rte
  index was checked: it takes a real entry. `record` uses `.get` already.
- **`BindError::parts`.** The four new variants are byte-exact with 17.11's
  texts (`gf.out`, `gate3.out`, the card's files), with no DETAIL and no
  HINT.
- **Defects found.** C-2f-F3, an aggregate's placement over an output
  column, is the only one in the card's own new code. The rest are
  pre-existing (F1, F4, F5).

## Security hunt
- **The pilot's classes on the tip** (the first session; `sweep/diff-tip.tsv`):
  - 175,634 scenarios, 9,117 differences.
  - **U (17.11 denies, `check` passes): 1,012.** Q-1's equality functions
    are 1,006 (texteq 391, numeric_eq 192, int4eq 164, array_eq 148,
    booleq 93, int8eq 15, interval_eq 3). Q-2's I/O functions are 6 (int8out
    3, varcharin 3).
  - The base's S1 (133), S2 (42) and S3 (1,463) U rows are gone. The 12
    rows the classifier still calls "S3" are Q-1 functions inside INSERT
    clauses.
  - **O (17.11 runs, `check` denies)** are §8 O-8's kinds: unread FROM
    outputs, constant-false quals, and T-2's H07/H09 forms. The rest
    (−UPDATE 108) is the double's `relation_columns` on `ins_conflict`.
  - No PANIC and no XX000. The base's 465 XX000 rows (N-1) are gone.
- **The gate's own forms.** On 17.11: the first session's `pg/gf.sql`
  (c91417dd…) → `gf.out` (70e78ac8…), and this session's `pg/gate3.sql`
  (8ee4067f…) → `gate3.out` (712d1fbc…). Same pinned image and
  `run.sh` (13d6d0a9…), through `nb-podman run --rm --network=none --user
  postgres`, one container, none left.
  - Denied `varchar` or `numeric` on 17.11, and passing at the tip (probe
    `probe3-tip.tsv`, a2bf5b97…) and at the base (`probe-w-*.tsv`):
    - W01 `INSERT INTO tv(v) VALUES (NULL), ((SELECT v FROM tv LIMIT 1)) LIMIT 2`
    - W02 `INSERT INTO tv(v) VALUES (NULL::varchar) LIMIT 1`
    - W05 `INSERT INTO tv(v) SELECT NULL::varchar FROM tv LIMIT 1`
    - W07 (W01 with `ORDER BY 1`), W08 (W01 for `n`), W12 (`OFFSET 0`),
      W13 (`… UNION ALL SELECT NULL::varchar`), W14 (`FETCH FIRST`)
    - V01 `… SELECT NULL::varchar FROM tv ORDER BY 1`
    - V02 `… SELECT DISTINCT NULL::varchar FROM tv`
  - **Controls**, each the same on both sides. W03 and W04 (the row path),
    W06 (a pulled-up INSERT … SELECT, which 17.11 folds), W09 and W11 run.
    W10, W15 and V03 (a FROM subquery with LIMIT) are denied.
  - This is C-2f-F1. The pilot's corpus has no INSERT source with a NULL
    leaf into a typmod'd column, so the sweep could not meet it.

## Panic hunt
- **Probes.** No statement panicked: the sweep, the first sessions' 137 +
  37 + 21 probe statements, and this session's 18 statements and 6 cost
  towers.
- **Code.** The two new `rte` reads use `.get`. No `levels` index happens
  without a level: `level()` saturates, `pop_level` pops, and the outputs
  level closes on every path.
- **Stack.** The crate's contract is 16 MiB in a debug build
  (`lib.rs`). On it every probe statement binds. A first run of the cost
  probe on a 2 MiB test thread, outside that contract, overflowed, so it is
  not a finding.

## Mutation evidence
- **The card's 18 die**, each on a row its line names. Each log shows the
  crate compiled from the mutated fresh extract, and every panic is a test
  assertion in `tests/`, none in `src/`:
  - 01 H23 and the `NULL::varchar(2)[]` First row; 02 y04 and 16 pairs;
    03 y10, H06; 04 A1, A2, H04, H05, H09; 05 y04, H01, H13;
  - 06 y13; 07 I07, I01–I03, I09–I11; 08 L01; 09 L05; 10 R3; 11 g8;
  - 12 e50, Y01; 13 G1; 14 P7; 15 G5; 16 G01; 17 U1; 18 P2.
- **The gate's own (14).** Each was applied to a fresh `git archive -m`
  extract, built into a copy of the pristine target with the crate's
  artifacts deleted, and run on the five test binaries. The pristine pass
  was green before, between and after (`logs/pristine-*.log`). The
  definitions are in `mutants.py`, `mutants2.py` and `mutants3.py`.
  - **Killed:** G1 (an unknown NULL takes the target typmod), G3 and G6
    (LIMIT/OFFSET or FETCH keep the row path), G4 (a pushed ORDER BY loses
    to the inner one), G5 (`own` everywhere), H2 (the minus before the
    parse), and H3 and H4 (a lock or an ORDER BY keeps the row path).
  - **UNCAUGHT, each shown to change behaviour by the gate's probe on the
    mutated extract:**
    - G2 (outputs shadow a subquery's own columns): Z1 binds instead of
      42883.
    - G7 (the refusal's aggregate counter never decremented): Z5 and Z7
      give 42803.
    - H1 (`own` lost through parentheses): `(VALUES (1)) FOR UPDATE` binds.
    - J1 (a bare output column ignored): `… UNION … ORDER BY (a)` is 0A000.
    - J3 (no Subquery barrier for a general VALUES): `INSERT INTO t(a)
      VALUES (a) LIMIT 1` binds, reading `t.a`.
    - J2 (the typed-NULL shortcut kept for an array target in assignment)
      cannot be observed: the double has no typmod'd array column.
  - The rows are C-2f-F1 (b) for J2 and C-2f-F2 for the rest.

## Draft 4 (`card/v3-C-2-SPEC-4` at ce2a5c8a, doc sha256 a3274b49…)
**Agreements.** Draft 4 states D-1 to D-7 as this card does:
- §3.4's array rule and its typed NULL;
- §3.6's typmod rule and its observed list;
- §3.8's general VALUES source, its locks and its DEFAULT.

It states F4's 42846 and §2.6's ORDER BY rules for VALUES, set operations
and parenthesized queries, as D-9 (a)–(d) do.

**Conflicts with the tip, each for draft 4's implementing card.** None is
a defect under draft 3.
- **L04's DETAIL.** Draft 4 §3.8 gives `There is a column named "a" in
  table "u", …`. The row asserts no DETAIL (T-3).
- **A non-integer constant that is not a number.** Draft 4 §2.6 gives
  42601 for `VALUES (1) ORDER BY 'x'` and `… UNION … ORDER BY 'x'` (and for
  a lone SELECT). The tip binds the first and gives the set operation's
  0A000 for the second (D-9 (e) covers numbers only; T-6).
- **LIMIT and OFFSET over parentheses.** Draft 4 moves them in, with 42601
  `multiple LIMIT clauses not allowed` and `multiple OFFSET clauses not
  allowed`. The tip keeps T-5's rule (`(SELECT a FROM t LIMIT 1) LIMIT 1`
  binds).
- **I/O casts.** Draft 4 §3.4 and §5.1 record the output and input
  functions (Q-2's ruling). The tip's `x::T[]` I/O node records none
  (R1, R2, k1).
- No pair of draft 4 is of C-2f-F1's class. Its INSERT pairs on `tv` are
  `VALUES ('abcd')` and `VALUES (1234.567)`.

## NITs
- **NIT-1.** Each of the five test files gains a C-2f paragraph in its
  module doc, and one pointer comment is added above the parenthesized
  rows. These are outside Limit 8's list, but true and the house
  convention.
- **NIT-2.** `find_bare`'s `(position + 1) as u16` wraps past 65,535
  outputs, as `query.rs`'s existing `(i + 1) as u16` does. The binder has
  no 1,664-entry target-list limit (PG17: 54011). It wraps; it does not
  panic.
- **NIT-3.** A lone SELECT's position past `i64::MAX` prints `i64::MAX`
  (`unwrap_or`). That is T-6's ground: 17.11 gives 42601 there.
- **NIT-4.** The card's Table 3 and mutant 7's line name I04, which cannot
  be a row (ruling above).

## Follow-ups
- **C-2f-F1 (binder, security, risk tier R; holds the block on
  `privileges::check` with C-2g; `src/bind/query.rs`
  `coerce_query_to_columns`, cards C-2c/C-2d, with D-1's shortcut; must
  merge before the block lifts): an INSERT source's assignment is coerced
  in its leaves, so a NULL leaf hides the length coercion.**
  - **What 17.11 does.** 17.11 denies `varchar` or `numeric` for W01, W02,
    W05, W07, W08, W12, W13 and W14 (`gf.out`), and V01 and V02
    (`gate3.out`). `check` passes each, at the tip and at the base.
  - **Why.** PG17 coerces the source subquery's output column, and checks
    EXECUTE on the length function unless its planner pulls the subquery
    up and folds the strict call over a NULL (W06 runs). It cannot pull up
    a source with ORDER BY, LIMIT, OFFSET, FETCH, DISTINCT, grouping or a
    set operation, so no general VALUES source (D-5) is pulled up.
  - **What the binder does.** `coerce_body_to_columns` coerces each select
    item, VALUES row and set-operation arm instead. A NULL leaf takes the
    scalar shortcut, a leaf already of the target typmod builds nothing,
    and nothing records the function.
  - **The fix.** Coerce at the source's output: when an output column's
    typmod (D-2/D-4 over the source) differs from the target's, build and
    record the length node. Or never apply the scalar NULL shortcut inside
    an INSERT source, which is stricter for W06, §8 O-8's kind.
  - **The rows.** The ten pairs, as `r2` with INSERT on `tv`, and the
    controls W03, W04, W06, W09, W11 and V03.
  - **(b) The assignment half of S1 has no row** (mutant J2 survives). Give
    the double a typmod'd array column and pin `g2e3.out` Z1/Z2 (INSERT and
    UPDATE of NULL into a varchar(2)[] column → denied `varchar`).
- **C-2f-F2 (tests only, risk tier F; `tests/bind_surface.rs`): rows for
  five gate mutants that survive.** Each is observed on 17.11 in
  `gate3.out`:
  - G2: `VALUES (1) ORDER BY (SELECT column1 FROM (SELECT 'x'::text AS
    column1) s) + 1` → 42883 `operator does not exist: text + integer`.
  - G7: `VALUES (1) ORDER BY count(*) + count(*)` → the VALUES refusal
    (17.11: XX000 at execution, P42's class), and `SELECT 1 UNION SELECT 2
    ORDER BY count(*) + count(*)` → the set operation's 0A000.
  - H1: `(VALUES (1)) FOR UPDATE` → 0A000 `FOR UPDATE cannot be applied to
    VALUES`.
  - J1: `SELECT 1 AS a UNION SELECT 2 ORDER BY (a)` binds.
  - J3: `INSERT INTO t(a) VALUES (a) LIMIT 1` → 42703 `column "a" does not
    exist`. 17.11 adds a DETAIL, which is T-3's and draft 4's.
- **C-2f-F3 (binder correctness, not privilege; before C-8's G3; D-9 (b),
  `find_bare`): an aggregate over a VALUES output column, in a subquery of
  the ORDER BY, binds.**
  - The output reference carries `Expr::NO_LEVEL`, so in `VALUES (1) ORDER
    BY (SELECT max(column1))` the `max` is placed in the subquery. The
    statement binds and runs here (probe Nf; also K08, K27).
  - 17.11 fails with XX000 `Aggref found in non-Agg plan node` (`gf.out`
    X07). That is the class card C-2e maps to the VALUES refusal (P42).
  - By Work 5 rule 2 the column is an outer reference, and by §2.6 the
    aggregate belongs to its level, the ORDER BY's own, so the VALUES
    refusal applies.
  - **The fix.** Give an output reference the outputs level as its
    `var_level`. The rows are X07, K08 and K27.
- **C-2f-F4 (pre-existing, card C-2a; a resource bound, before C-5 serves
  client statements): an aggregate's arguments are bound twice, so binding
  time and the record double at each level of aggregates over subqueries.**
  - **Measured** (`probe3-tip.tsv`; debug build, 16 MiB stack):
    - 574 bytes, 12 levels over a 64-term innermost subquery: bound in 45 s,
      16,383 relation entries;
    - 428 bytes, 14 levels, 16 terms: bound in 33 s, 65,535 entries.
  - The orphans are G01's third entry.
  - **At the base** the same doubling holds for subqueries without columns
    of their own (the first session's depth probe: 65,535 entries at depth
    14, base and tip). N-1's fix extends it to subqueries with columns,
    which the base refused with XX000 after one pass.
  - **The fix.** Run the nesting check over the arguments bound once, or
    drop the first pass's range-table entries. G01's record then has two
    entries.
- **C-2f-F5 (pre-existing binder and parser divergences outside draft 4,
  not privilege; before C-8's G3):**
  - (a) `INSERT INTO t(a) VALUES (a)` binds the target's column on the row
    path. 17.11 gives 42703 with DETAIL (`gf.out` X01). It records SELECT
    on `t.a`, so it is stricter.
  - (b) `INSERT INTO t(a) VALUES (2) RETURNING t.a` is 42P01 here; 17.11
    runs it (X02).
  - (c) A parenthesized or doubly negated number in a VALUES or
    set-operation ORDER BY is an expression here. `VALUES (1) ORDER BY
    (2)` binds, and 17.11 gives 42P10 (X04, observed). `(1)`, `-(1)`, `- -1`
    and `(99999999999999999999)` bind too (probes Gm, K17–K19), where PG17's
    grammar drops the parentheses and folds each minus into the constant
    (not observed).
  - (d) By (c)'s cause, `SELECT 1 AS a UNION SELECT 2 ORDER BY (1)` takes
    the expression path to the set operation's 0A000, where PG17's grammar
    makes it position 1 (code reading on both sides; neither run).
  - (e) Parser-surface items for the pin card (§8 O-6's class):
    `SELECT (VALUES (1))` is 42883; `… FETCH FIRST (SELECT …) ROWS ONLY` is
    42601 (I04); `SELECT (VALUES (1) ORDER BY …)` is a parse error.

## Delivery
- **The commit.** This file is the one file of the verdict commit on
  `card/v3-C-2f`, over efd7c92d. Nothing else was edited, and every mutant
  was reverted (each ran on a deleted fresh extract).
- **The evidence** is under `~/.cache/nv3-review/gate-C-2f/`:
  - `fresh-gate.*`;
  - `logs/` (32 mutant diffs and logs, the pristine passes);
  - `sweep/`;
  - `pg/` (`gf`, `gate3`);
  - `probe-src/` and the `probe*.tsv` files.
- **Cleanup.** No container is left. Extracts were deleted as the runs
  ended.
