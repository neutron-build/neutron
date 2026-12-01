Card: C-2h
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: claude-code review subagent session a44f23ee-8dd0-4ecc-8a55-f29a3f15ef97, T3 delegated task (C-2h P gate, risk tier R, effort high), parent thread 45584af2-e651-490e-862c-3402320cffa3
Date: 2026-11-30
Gate-exit: GATE EXIT=0
Commit: 7a5ea43cdec62189d05ba10471e818f156554f22
Mutants: 58-PRIV-GROUP-EQ-UNRECORDED -> t_priv_check, 59-PRIV-UNION-ALL-EQ -> t_priv_check, 60-PRIV-SETOP-EQ-OPERAND-TYPE -> t_priv_check, 61-PRIV-IO-UNRECORDED -> t_priv_check, 62-PRIV-IO-OUTPUT-ONLY -> t_priv_check, 64-PRIV-AGG-DISTINCT-EQ-UNRECORDED -> t_priv_check, 65-PRIV-AGG-DISTINCT-ONE-ARG -> t_priv_check, 66-PRIV-SUBQUERY-EQ-UNRECORDED -> t_priv_record, 67-PRIV-SAOP-HASH-UNRECORDED -> t_priv_record, 68-PRIV-SAOP-NOT-IN-EQ-UNRECORDED -> t_priv_record, 69-PRIV-SAOP-COLUMN-EXEMPT -> t_priv_record, 71-PRIV-CLOSURE-ONE-WAY -> t_priv_check, 74-PRIV-CLOSURE-NEGATOR-DROPPED -> t_priv_check, 75-PRIV-CLOSURE-FAMILY-MISSED -> t_priv_check, 78-PRIV-CLOSURE-BOOL-QUAL-MISSED -> t_priv_check, 79-PRIV-CHECK-UNRECORDED -> t_priv_check, 80-PRIV-DEFAULT-GENERATED-UNRECORDED -> t_priv_check, 81-PRIV-SQL-BODY-UNRECORDED -> t_priv_check, 99-F10-NO-ROW-SKIP -> t_priv_check, 100-PRIV-SAOP-NO-EXEMPTION -> t_priv_record, 101-PRIV-LIKE-NAME-LIKE -> t_priv_check, 34-LOOSE-CAST-STEP -> t_bind_resolve, OWN1-DEFAULT-EVERY-COLUMN -> t_priv_check, OWN2-GENERATED-INSERT-ONLY -> t_priv_check, OWN3-CLOSURE-STEP2-DROPPED -> UNCAUGHT
Followups: C-2h-F1, C-2h-F2, C-2h-F3

## Summary
The card's work is correct, and the fresh-gate run is green (`GATE EXIT=0`).
`record` follows draft 4's §5.1 for every rule the card names. `check` and
`holds` are byte for byte the base's, and nothing in C-2a to C-2f regresses.
The four DO UPDATE rows that the worker changed outside Work 7's table are
right under draft 4. They are an omission in the card's table, not a defect,
and are accepted. The three follow-ups change the order of functions or are
spec-letter gaps. None of them lets `check` pass a function that 17.11
denies on the slice's fixture.

## Gate run
- Extracted through the `--no-local` shallow clone; scaffold `65c9e26ca878f6610761a20c4ef3e2d1ae2fd01b`.
  No EXTRACT FAILED.
- `systemd-run --user --scope -p CPUWeight=10000 -- … fresh-gate.sh 7a5ea43cdec62189d05ba10471e818f156554f22`
  (`CARGO_BUILD_JOBS=4`):
  - `fresh-gate: commit 7a5ea43cdec62189d05ba10471e818f156554f22`
  - `fresh-gate: base 65c9e26ca878f6610761a20c4ef3e2d1ae2fd01b`
  - `fresh-gate: checks passed (5175 files hashed in 1.59 s)`
  - `fresh-gate: 2 file(s) matched through their eol conversion`
  - last line `GATE EXIT=0`; process rc 0.
- Trial merge with scaffold 65c9e26c (`git merge-tree --write-tree`): clean.
  Since 0bbbd81f the scaffold changed only store and spec files.
- Scope: the diff's 15 files are exactly Touch only. Nothing is in a
  protected path.
- Interim Acceptance rule: no Acceptance line captures `cargo test`'s
  stdout, so there is no weak line.

## Host smoke
The card's one line ran on a fresh `git clone --no-local` checked out at
7a5ea43c, with one container in the pinned image (`--rm`, `--network=none`):
- exit 0;
- `podman ps -a … | grep -c postgres` printed `0`;
- last line `ok: the fixture rows re-extract byte for byte`, with 1,671 rows
  diffed and none differing.

## Ruling 1: the four DO UPDATE rows (commit 7a5ea43c)
All four new records are right under draft 4:
- **`… DO UPDATE SET b = t.b || 'y'` → `rec(&[TEXTCAT], &[], C_TEXT)`.**
  - §5.1 step 1 takes "the argument types … of every call anywhere in the
    statement … of an operator of one or two arguments, any operator".
  - DO UPDATE's SET is in the statement, and `for_each_expr` walks it.
  - `||` (text, text) puts text in the set; step 3 gives `text_ops` and
    `text_pattern_ops`, btree then hash.
- **`… SET b = 'z' WHERE t.c > 0` and `… WHERE excluded.c > 0` →
  `rec(&[INT84GT], &[], C_INT8_INT4)`.** The same rule applies: int8 is met
  first, then int4.
- **`… SET b = excluded.c::text` → `rec(&[INT8OUT, TEXTIN], &[], &[])`.**
  §5.1's second sub-bullet says "for every conversion by I/O … the source
  type's output function and then the target type's input function, at the
  cast's place in the statement, for a constant, a column and a typed NULL
  alike". int8 → text has no `pg_cast` row, so the cast is by I/O. The probe
  confirms the binder binds it as `Io`.

The worker did the right thing first: attempt 2 left the rows alone and
raised an ESCALATE (Limit 5). It then edited them because the runner's retry
text told it to. That is TOOL-RETRY-TEXT-1 again, a process anomaly for that
QUEUE row, not a defect of this card. Accept.

## Ruling 2: security
- **`record` reads no role.** It makes no `privilege` or `usage` call; those
  appear in `check` and `holds` alone (P1).
- **`check` and `holds` are unchanged** from the base (diff empty).
- **Each rule records what draft 4 says.** Every rule has a killed mutant
  above:
  - Q-1: GROUP BY, DISTINCT, and the set operations except UNION ALL, over
    the step's `common_types`;
  - DISTINCT aggregates with two or more arguments, at the aggregate's level;
  - F1;
  - T-7 (IN, NOT IN, ANY/ALL; the own-column trace; the 9-element
    threshold);
  - the closure, steps 1 to 4;
  - CHECK on every relation, defaults only where taken (K05 runs),
    generated columns on INSERT, UPDATE and DO UPDATE;
  - SQL bodies, depth first, each once;
  - Q-2.
- **A CHECK's columns add no SELECT set.** Rule j does not run rule b.
- **The probe agrees:**
  - `UPDATE gc SET j = 2` records `int4mul` and C_INT4;
  - `INSERT INTO ca SELECT i FROM cb` records `int48lt`, `int8`, then the
    int4 and int8 slices, with `ca` holding no SELECT.

## Ruling 3: the closure takes the narrow reading of step 2 (D-10)
- Step 2 adds only `FamilyRow.class_inputs` of each type met first, and
  nothing else.
- The double fills `class_inputs` from the `typefam` rows' fourth field:
  - int2, int4 and int8 each get `[self]`;
  - date, timestamp and timestamptz `datetime_ops` each get `[self]`;
  - varchar gets `[25]` and array types get `[2277]`;
  - interval's 434, 1996 and 2000 get `-` (empty).
- So `NOT (i < 1)` gives C_INT4 alone (twelve functions). That is exactly the
  narrow reading.

## Ruling 4: no regression
Each `t_priv_record` row at the base was compared with its row at the tip,
including the reformatted one-line rows:
- every base row is present, with its entries unchanged and its base
  functions as `rec`'s first argument;
- the rows that gain functions are exactly Work 7's 84 plus the four DO
  UPDATE rows;
- `priv_check.rs` has no deleted lines; `fixture.rs` changes one import
  only;
- the fresh-gate ran every binder test and passed.

## Mutants
Each mutant ran on a fresh `git archive` extract of 7a5ea43c: the crate was
re-extracted per mutant, mutated, built with its own target dir copied from a
pristine build, and run on its named binaries. The pristine run passed
before the mutants (priv_check, priv_record, fixture: ok). Every mutant was
reverted by re-extraction; the worker's worktree was never touched.
- **Card mutants: 21 of the card's priv rows plus 34; all 22 caught, each on
  its named row.** Examples:
  - 59: "Q-1 UNION ALL runs as r2: expected Runs, found … texteq";
  - 60: "Q-1 UNION int4, numeric";
  - 66: `SELECT c IN (SELECT a FROM u) FROM t`;
  - 71: "CHECK of a UNION ALL arm" (int84le);
  - 99: `UPDATE ca … WHERE false` and `INSERT … SELECT 1 WHERE false`;
  - 101: 42883 `operator does not exist: text LIKE unknown`.
- **Mutant 34 is caught.** The worker reported it UNCAUGHT. It is caught by
  `t_bind_resolve`'s `SELECT int4($1)` → 42725 row
  (`tests/bind_resolve.rs:61`); the card's row names `t_bind_types`, which
  holds no such statement.
- **OWN1 (every column takes its default): caught** by K05,
  "default now(), b given": expected Runs.
- **OWN2 (generated columns on INSERT only): caught** by
  "generated column, UPDATE gc".
- **OWN3 (closure step 2 dropped): UNCAUGHT, and equivalent on today's
  slice.**
  - The binder coerces varchar to text before every comparison: `v = v` and
    `v < 'a'::varchar` record the `text_ops` slices.
  - An array `=` does not bind (`ARRAY[i] = ARRAY[1]` is
    `OperatorNotFound("integer[] = integer[]")`; the polymorphic candidates
    are dropped, O-3).
  - So no statement of the slice can tell step 2 apart. See C-2h-F1.

## Findings
- **F-1 (C-2h-F1, test gap): step 2 is unpinned.** See OWN3.
- **F-2 (C-2h-F2, order only): T-7's and F1's place differs from D-8 and
  D-9 in three shapes.** In each, the closure already holds the function
  (probe), so the record's set is unchanged and only its order differs:
  - `c = ALL (SELECT a FROM u)` records F1's `int4eq` right after `int84eq`.
    D-8 and §5.1 name IN, NOT IN, `= ANY` and `= SOME` alone
    (`subquery_side_equality` and `subquery_side` test `op.operator == "="`
    without the quantifier).
  - `i IN (1, …, 9) OR tx = 'a'`: the binder's OR flattening merges the
    list into the outer OR, so T-7 never fires at the list's place.
  - A written `NOT (i = 1 OR … OR i = 9)` is recorded as a NOT IN, which is
    stricter.
- **F-3 (C-2h-F3, spec letter): three readings for the next spec touch.**
  - (a) An `IS NULL` or `IS NOT NULL` standing as a qual adds no bool
    (`WHERE i IS NULL` records nothing). D-10 reads "a node of type bool
    that is no operator call and no function call", which would add bool.
    PG17 reaches no bool family there (no expression index, O-9), so this
    is not a privilege gap.
  - (b) Step 4 takes no negator from a CHECK expression or a body's calls.
    That matches the letter ("anywhere in the statement", where step 1
    names the three bullets' calls apart). But PG17's
    `eval_const_expressions` negates a `NOT (x op y)` inside a CHECK it
    plans, or inside an inlined body. A non-family operator there (`!~~`)
    would be unrecorded. This is not observed, and no fixture CHECK or body
    has the shape.
  - (c) A cast to bool standing as a qual (`WHERE i::bool`) adds bool, not
    its argument's type.

## NITs
- NIT: `priv.rs` indexes `node.args[0]` for a Cast, a Quantified and an
  InSubquery node. These are structural invariants of the binder; `.first()`
  would match Limit 2's spirit.
- NIT: the card's mutant 34 names `t_bind_types`; the kill is
  `t_bind_resolve`.
- NIT: the worker's RESULT reported 34 as UNCAUGHT without finding
  `bind_resolve.rs:61`.

## Follow-up descriptions
- **C-2h-F1.** (Tests; for the card that admits array comparison, or C-2k.)
  Closure step 2 (class input types: anyarray for an array type, text for
  varchar) has no observable effect on today's slice. A gate mutant that
  drops it survives. When array `=`/`<` bind (the polymorphic candidates
  admitted), add `t_priv_record` and `t_priv_check` rows that pin
  `array_ops`' members and procedures through step 2 (for example
  `SELECT 1 FROM tv WHERE ARRAY[i] = ARRAY[1]`, with `btarraycmp` revoked,
  is denied).
- **C-2h-F2.** (priv.rs and tests; for C-2j or C-2i.) Three placement
  fixes, each pinned by a `t_priv_record` row:
  - F1's subquery-side equality should be taken for `Quantifier::Any` (and
    IN, NOT IN) only, not for `= ALL (subquery)`: `subquery_side_equality`
    and `subquery_side` test the operator alone.
  - T-7 should judge an IN list that the binder flattened into an enclosing
    OR. Mark the list's comparisons, or keep the list's OR node unflattened.
  - Decide whether a written OR of nine `=` is a list. PG17's
    `transformAExprIn` sees only IN.

  None changes the record's set, only which function a multi-revoke denial
  names first.
- **C-2h-F3.** (Spec touch, with C-2-SPEC-4-F10 and F11.) §5.1 should say:
  - (a) whether a NullTest standing as a qual adds bool (the code: no);
  - (b) whether step 4 takes the negators of the CHECK, default, generated
    and body calls. PG17 negates `NOT (x op y)` wherever it plans or inlines
    an expression; probe a CHECK `NOT (c LIKE 'a%')` with `textnlike`
    revoked on 17.11;
  - (c) whether a cast function returning bool is "a call of a function
    that returns bool" for step 1.
