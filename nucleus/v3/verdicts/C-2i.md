Card: C-2i
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-5 (medium)
Gate-session: nv3-C-2i-regate-2 (narrow P re-gate 2; it wrote neither the card nor any commit of the branch)
Date: 2026-12-18
Gate-exit: GATE EXIT=0
Commit: 2b4dae9d730a99a4776e2265f199bdd2860a0d56
Mutants: this session: R1-1 -> t_bind_surface, R1-4 -> t_bind_surface and t_priv_record, F1-2 -> t_bind_surface and t_priv_record, F2-2 -> t_bind_names and t_priv_check and t_priv_record, F2-3 -> t_bind_surface, card 05 -> t_bind_surface, card 09 -> t_bind_surface, card 12 -> t_bind_surface, card 14 -> t_bind_surface and t_priv_record, card 15 -> t_bind_surface and t_priv_record, OWN-X2 -> t_bind_surface, OWN-2-ALL-ENTRIES-WALKED -> UNCAUGHT (C-2i-F7), OWN2-A-NESTED-OUTERMOST -> UNCAUGHT (C-2i-F7), OWN2-B-SECOND-KEY-REBINDS -> UNCAUGHT (C-2i-F7), OWN2-C-RETURNING-NAMES-KEPT -> UNCAUGHT (equivalent), OWN2-D-LEVEL-IGNORES-NESTED -> UNCAUGHT (equivalent); the dead re-gate's saved runs: R1-2 and R1-3 and F1-1 and F2-1 and F2-4 and OWN-1 -> caught (test binaries failed), OWN-2 and OWN-2a -> UNCAUGHT (C-2i-F7)
Followups: C-2i-F2, C-2i-F4, C-2i-F5, C-2i-F6, C-2i-F7, C-2i-F8

## Summary
The rework delivers R1, C-2i-F1 and C-2i-F3, and the range-table and record
half of C-2i-F2. No wrong result, scope breach or uncaught named mutant was
found in its four commits (b74698e5, fa065ca4, 6c65ae64, 2b4dae9d). The other
half of C-2i-F2, the bound tree's nodes, is still exponential; it is strictly
better than the base, nothing calls the binder from a network, and it is
carried by a named card, **C-2l**. Three rows are missing (C-2i-F7); in each
case the tip itself agrees with PG 17.11.

Two defects that predate the card were found or confirmed here: a position
after a wildcard (C-2i-F4, one form of which is a **wrong result**) and an
unknown select item under an INSERT or a set operation (C-2i-F5).

## The gate run relied on
- **The saved run, not one of this session's:** the dead re-gate's
  `~/.cache/nv3-review/regate-C-2i/gate.out` (sha256 712ff831…). Its lines say
  commit 2b4dae9d730a99a4776e2265f199bdd2860a0d56, base
  e7a7767ab297b29167e55e5555cbedad4d442c51, `checks passed (5179 files hashed
  in 3.31 s)`, two eol conversions, `EXIT=0` on every STEP, 1305 tests passed
  and 0 failed, then `GATE EXIT=0`. One line follows it, `rc=0`, which the
  caller's wrapper appended; it is not the gate's.
- **Why it still holds.** The `fresh-gate.sh` and `git-env.sh` it ran are byte
  for byte those of e7a7767a and of today's scaffold. The scaffold has moved to
  67f2bd95f30daaaab9b641cc1fda061570036cf7 by 7 files: nucleus-store tests, two
  `src/buf/` doc edits and A-4a-G's verdict. No script, tool or Cargo file
  changed.
- **Trial merge** on 67f2bd95 in a detached worktree, since removed: clean,
  10 files. The merged `crates/nucleus-sql` tree is the tip's, 074a49f7….
- **This session's own pristine pass** on a fresh extract of the tip:
  `bind_surface`, `priv_record`, `priv_check` and `bind_names` all pass.

## Rework review
- **Scope: ok.** Nine files under `crates/nucleus-sql`, all in Touch only,
  plus this verdict.
- **R1: delivered.** `argument_levels` walks the arguments' nodes, their
  subqueries and the range-table entries the arguments opened, iteratively, and
  skips deeper columns. P1 to P3 are 42803 and P4 binds, as the list asked.
- **C-2i-F1: delivered.** Nested iff the inner aggregate's level is at or
  outside the outer one's and no argument column is deeper. In index terms that
  is PG17's `Min(min_varlevel, min_agglevel)`.
- **C-2i-F2: half delivered.** The item is bound once: depth 10 gives 12
  entries. The nodes are still doubled (E1 below).
- **C-2i-F3: delivered** as two `t_priv_check` rows of §8 O-8's kind.
- **Both NITs of the first gate: done.**
- **The cost test** reads counts and no clock (Limit 3).

### Mutants
Fresh `git archive` extract and target copy per mutant, the four named
binaries, two at a time, everything deleted after. The first gate's walk stands
for code the rework did not touch (cards 01, 02, 03, 07, 10, 11). Those the
rework's diff reaches (05, 09, 12, 14, 15, OWN-X2) were re-run and are caught.
All ten of the rework worker's R1, F1 and F2 mutants are caught: five here,
five in the dead re-gate's saved runs. I adopt that session's OWN-1 (`<=` made
`<`) and add four of my own.

Survivors, each ruled:
- **OWN-2 and OWN-2a** (the same diff: every range-table entry is walked, not
  only the arguments'). A missing row inside R1's claim, not a defect. One
  statement tells them apart:
  `SELECT (SELECT (SELECT u.a + (SELECT count(1) FROM u u3) FROM u LIMIT 1) FROM u u2 LIMIT 1) FROM (SELECT x.a FROM (SELECT t.a FROM t) x) s`
  binds at the tip and runs on 17.11 (2, 2, 2); the mutant refuses it, 42803
  `u.a`. C-2i-F7.
- **OWN2-A** (the outermost nested aggregate is kept, not the innermost). A
  missing row inside F1's claim. `SELECT (SELECT count(max(t.a) + max(u.a)) FROM u) FROM t`,
  and the same with the two swapped, are 42803 nested at the tip and on 17.11;
  the mutant binds both. C-2i-F7.
- **OWN2-B** (a second key on the same item rebinds it). A missing row inside
  F2's claim. `SELECT (SELECT a FROM u LIMIT 1) FROM t GROUP BY 1, 1` has 2
  entries at the tip, 3 under the mutant and 4 at the base. C-2i-F7.
- **OWN2-C** (RETURNING's names are not popped): equivalent. `bind_insert` pops
  the whole level before anything can read them.
- **OWN2-D** (the placing level ignores the nested one): equivalent. Where the
  two differ, the next test has already refused the statement as nested.

These are follow-ups and not a REWORK cause: no named mutant survives, the
rework list's own rows are all present, and the tip is right in all three.

## What was re-run and what was taken
- **Re-run here, on fresh extracts:** the survivors' statements, the
  follow-ups' statements and Q11's at the tip; 19 statements also at the base f24cbe27 and on the E1 prototype; the
  towers to depth 10 for GROUP BY, ORDER BY, BETWEEN and IN, and to 6 for CASE.
- **Re-run here, on PG 17.11:** `regate2-C-2i/pg/g2.out` (cce49d13…), `g3.out`
  (dced1022…), `g4.out` (bcdadc04…).
- **Taken from the GLM probes:** every time and memory figure, depths above 10,
  PG's InitPlan counts at depth, `pg/e1fix*.out`, the prototype's own mutant
  results, and the six of E3's nine rows not listed under Q11.

## Rulings on the three ESCALATEs
**Q1 (E1). It does not block the merge.** No crate depends on `nucleus-sql`,
and the tip is better than the base in every measure. C-2i-F2 stays open for
its node and memory half, carried by card **C-2l**. "Must close before any
network-facing caller" is met by a row with a named card only if that card is a
Need of C-5; the orchestrator adds it there.

**Q2 (E1). The fix is a card after this one, in shape A:** a group key that is
a select item refers to it. B (a shared handle) is refused: it keeps two owners
and asks every walk to remember identity. C (a count budget) is refused: it
would refuse statements PG 17.11 runs. §1.1's merged-column rule is the
precedent for A.

**Q3 (E1). The cost test bounds a node count beside the range table:** yes, a
count and never a clock. The parse step's nesting limit is an accepted bound on
depth only once nodes are linear. It is not a bound on today's damage, where
depth 22 is 2^22.

**Q4 (E1). 2b4dae9d's doc sentence stands.** It speaks of walks over the two
copies, and that is true. "Linear in memory" in the worker's RESULT is the only
wrong phrase. C-2l replaces the sentence when it removes the copies.

**Q5 (E2). Out of this verdict's scope; a new row, C-2i-F6.** It predates the
card: the towers are the same at the base and the tip in the probes, and the
rework leaves `bind_order_by` byte-identical.

**Q6 (E2). ORDER BY takes shape A too:** the sort key refers to the select
item. A second copy, as `output_copy` makes, would only swap E2 for E1. The
clause that `tests/bind_names.rs` pins for the key must be settled in the card.
It is not added to C-2l; it is C-2i-F6's.

**Q7 (E2). O6 (`ORDER BY 'y'`) makes no new row:** it is a §2.6 defect that
C-2k's D-2 already fixes. **B4 (`BETWEEN SYMMETRIC`) is a parser-pin gap of
§8 O-6's kind** (17.11 runs it; here it is 42601): recorded in C-2i-F8, closed
by the card that moves the pin.

**Q8 (E2). The duplicate range-table entries are the mechanism of the cost
class,** not a separate record divergence; no privilege verdict depends on
them. C-2i-F6 closes them.

**Q9 (E2). BETWEEN is PG-equivalent in its results and its plan** (17.11 plans
two InitPlans for one written subquery) **but stays in C-2i-F6's cost class.**
PG being exponential is no reason for the binder to be: the card bounds it, by
sharing or by a recorded limit.

**Q10 (E3). `GROUP BY 'y'` is a §2.6 defect,** neither an O-8 row nor a
missing `texteq`: 17.11 gives 42601 `non-integer constant in GROUP BY`. C-2k's
D-2 fixes it. No new row; C-2k should name the pair `SELECT 'y' FROM t GROUP BY 'y'`.

**Q11 (E3). The nine rows stay.** §5.1 records each GROUP BY item's equality,
"a constant item's included (§8 O-8)", and the item is text after §3.3. 17.11
drops the constant key in planning, so it runs; we are stricter, by design.
The base recorded nothing, against the spec. Of the nine, E3-03, E3-04 and
E3-17 were re-run on both sides. PG does check it where the constant is
not visible to the planner: `SELECT x FROM (SELECT 'y' AS x FROM t OFFSET 0) s GROUP BY 1`
is denied `texteq`. The §5.2 pair is C-2i-F8's. The comment "as 17.11's is …
code reading, not run" is now known to mislead: 17.11 does make the key text,
but runs the statement. NIT 1.

**Q12. Yes.** This session resumed from the saved evidence, as checked above.

## Rulings on the E1 fix-card draft
Read: `E1-FIX.local.md`, `PRECHECK.md`, `prototype.diff` (adf8c1ca…). The
prototype was built here: the GROUP BY tower has 28 nodes at depth 8 and 34 at
depth 10, where the tip has 1,789 and 7,165; `GROUP BY 1, 1` has the same 28
and 34, where the tip has 36,084 and 324,768. The verdicts of all 19 extra
statements are the tip's.

- **Shape:** A.
- **Name:** **C-2l** (unused in PLAN and QUEUE).
- **Touch:** as drafted: `src/statement.rs`, `src/priv.rs`, `src/lib.rs`,
  `src/bind/query.rs`, `tests/bind_surface.rs`, `tests/priv_check.rs`,
  `tests/priv_record.rs`.
- **Tier:** R. A wrong type on the record path records the wrong equality.
- **Gap (a), §1.1 item 3** has no counterpart for a GROUP BY item that is a
  select item: a gap, C-2i-F8.
- **Gap (b), §5.1's GROUP BY sentence** reads as one type where 17.11 checks
  the leaf's and the set operation's: a gap, C-2i-F8. Denials of `int4eq` and
  `int8eq` were each re-run on both sides.
- **Gap (c), X-01 and X-03: no gap in the rule.** §2.6 already says a position
  is an output column. It is a code defect, C-2i-F4; the pairs go in C-2i-F8.
- **The card does not wait for spec text.** It is cut with (a) and (b) recorded.
- **Record order for a coerced leaf that holds a function:** dropped. The set
  is what §5 fixes; no row pins the order.
- **Shape A for ORDER BY:** not in this card (Q6).
- **Item (2)'s "revised by Opus": satisfied, with exactly these changes
  applied; no revision dispatch is needed.**
  1. ID C-2l in place of E1-FIX everywhere; `Class: core`; Gate P; tier R;
     `Status: ready` at the cut.
  2. Depends C-2i, C-2j, C-2k. Base: after C-2k's merge.
  3. Add C-2i-F7's rows to `tests/bind_surface.rs`: the OWN-2 statement binds;
     both OWN2-A statements are 42803 nested; the OWN2-B statement has one `u`
     entry and both keys are `SelectItem { item: 0 }`.
  4. Add `(SELECT {} FROM u GROUP BY 1, 1 LIMIT 1)` to the node-count towers,
     with the same bound.
  5. Add the mutants OWN-2, OWN2-A and OWN2-B from
     `regate2-C-2i/mutants.py`, re-anchored where the shape moved them.
  6. Apply NIT 1 and NIT 2 in the same test commit.
  7. At the cut, re-check every Old block on the new base. One that no longer
     occurs byte for byte because C-2k moved it is re-anchored; one whose
     meaning changed comes back to Opus.

## Follow-ups
- **C-2i-F2 (kept open, narrowed; DoS).** Each grouped level holds the level
  below twice, so nodes, time and memory double per level. Card C-2l. Must
  close before C-5.
- **C-2i-F4 (new; wrong result; predates the card).** A position counts
  projections, not output columns, so it is wrong after a wildcard.
  - `SELECT *, a AS x FROM t ORDER BY 2` sorts by `x` (attribute 1) here and by
    `b` on 17.11. The DISTINCT form has the same key.
  - Wrongly refused, 42P10, where 17.11 runs: `SELECT * FROM t ORDER BY 2`,
    `SELECT *, -a AS x FROM t ORDER BY 4`, `SELECT u.*, count(*) FROM u GROUP BY 1, 2`,
    `SELECT *, 1 FROM t GROUP BY a, b, c, 4`.
  - `SELECT * FROM t GROUP BY 1` is 42P10 here and 42803 `t.b` there.
  - Neither C-2k nor C-2l fixes it. Card **C-2m**, with C-2i-F6's ORDER BY
    half: both rewrite `bind_order_by`.
- **C-2i-F5 (new; predates the card).** An unknown select item under a context
  that coerces it.
  - `SELECT '1' FROM t GROUP BY 1 UNION SELECT 2` (and by name) binds as
    integer here; 17.11 gives 42804 `UNION types text and integer cannot be
    matched`, since grouping makes the item text.
  - `INSERT INTO t(c) SELECT '1' FROM t`, `c` being int8, is 42804 here; 17.11
    runs the same form, the constant staying unknown until the assignment.
  - Needs §3.3's sentence first (C-2i-F8), then a card.
- **C-2i-F6 (new; DoS; predates the card).** ORDER BY by position or name, a
  CASE operand, BETWEEN's and IN's left side bind one written expression more
  than once: 2,048 entries at depth 10 for ORDER BY, BETWEEN and IN. Opus
  writes C-2m. Must close before C-5.
- **C-2i-F7 (new; tests only).** The three missing rows above, in C-2l.
- **C-2i-F8 (new; spec text, with the C-2 spec touch of C-2h-F3).**
  - §1.1 item 3: a GROUP BY item that is a select item is a reference to it.
  - §5.1: the leaf's own type and the set operation's are both recorded.
  - §2.6: pairs for C-2i-F4.
  - §3.3: C-2i-F5's two contexts.
  - §5.2: the stricter pairs of Q11 and of C-2i-F3.
  - §8 O-6: `BETWEEN SYMMETRIC`.
- **Closed by this merge:** C-2i-F1, C-2i-F3.

## Notes
- NIT 1: `tests/priv_check.rs`, the C-2i-F2 row's comment and the file header, and
  the twin comment in `tests/priv_record.rs` (line 1080):
  say that 17.11 makes the key text and runs the statement, stricter here by
  §8 O-8, and drop "code reading, not run".
- NIT 2: the rework's comments that call PG's answers for P5, P6, N16 and N17
  code reading can now cite the dead re-gate's `pg/r2i.out`.
- NIT 3: `bind_conflict` still indexes `self.levels[level]` where `bind_insert`
  now uses `get_mut`.
- Method: plain `podman` cannot run in this session (`newuidmap … Operation not
  permitted`). PG ran through `bench/nbench/bin/nb-podman`, the form the brief
  names, which itself calls `systemd-run --user`. One container at a time, none
  left.

## What a MERGE launches
1. **C-2j at once. C-2h-F2 does not fold into it:** C-2j is tests only, and
   C-2h-F2 needs `src/priv.rs`. It keeps its row for a later `priv.rs` card.
2. **C-2k** after C-2j's merge.
3. **C-2l** (C-2i-F2, C-2i-F7) after C-2k's merge, with the changes listed. The
   three share `query.rs`, `statement.rs` or test files, so they do not stack.
4. **C-2m** (C-2i-F4, C-2i-F6): Opus writes it, after C-2l.
5. **C-2g's rework.**
6. **The C-2 spec touch** for C-2h-F3 and C-2i-F8.
C-5 gains C-2l and C-2m as Needs.
