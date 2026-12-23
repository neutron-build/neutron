Card: C-2s
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: nv3-C-2s-regate-2 (Claude Code session 60fe76c9-d45c-4e43-8b9d-c8c683da5555, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code)
Date: 2026-12-22
Gate-exit: GATE EXIT=0
Commit: bec2e8f65061bbfb7c037a386ec412f2ae8cef90
Mutants: OFFSET -> t_subquery_twice, VALUES-CELLS -> t_subquery_twice, VALUES-ROWS -> t_subquery_twice, SETOP-FIRST -> t_subquery_twice, SETOP-COUNT -> t_subquery_twice, FROM-COUNT -> t_subquery_twice, GROUP-PRESENCE -> t_subquery_twice, KEY-ADDED -> t_subquery_twice, LOCK-WAIT-NOT-MERGED -> t_subquery_twice, LOCK-NOT-PUSHED-DOWN -> t_subquery_twice, COMPARED-TWICE -> t_subquery_twice (does not end in 150 s), REPEATS-FORGOTTEN -> t_subquery_twice (does not end in 150 s), BOTH-PASS-ON-REPEAT -> t_subquery_twice, LEFT-OVER-REFUSED -> t_subquery_twice, LEFT-OVER-ACCEPTED -> t_subquery_twice, OUTPUT-LAST -> t_subquery_twice, GROUP-CELL-SHARED -> t_subquery_twice, ORDER-CELL-SHARED -> t_subquery_twice, NAME-NOT-OUTPUT -> t_subquery_twice, GROUP-OUTPUT-AS-ORDER -> t_subquery_twice, REPEAT-FIRST-ONLY -> t_subquery_twice, VALUES-NAMES-LOST -> t_subquery_twice, BEFORE-OF-OTHER-SIDE -> UNCAUGHT (gap: C-2s-F9), SORT-DIFFERS-IS-FINAL -> UNCAUGHT (gap: C-2s-F9), OUTPUT-FORGOTTEN -> UNCAUGHT (equivalent in answers, cost only), CELLS-IN-EQ -> UNCAUGHT (no comparison of statements in src reads it)
Followups: C-2s-F8, C-2s-F9, C-2s-F10

Verdict on rework 2, `5c3961af..bec2e8f6`. R2 is closed: the comparison no longer grows with
a power of the depth. Equality is 17.11's on 160,000 new pairs of key lists. One cost defect is
left, polynomial and not in the depth (C-2s-F9). R3 was ruled into C-2m-F4.

**What stands.** The diff touches `statement.rs` (the comparison's keys), `bind/query.rs` (four
initial values) and `bind_surface.rs`. All else the verdicts 862222f4 and 5c3961af judged stands.
Evidence: `~/.cache/nv3-review/gate-C-2s-3/`.

## 1. Cost

Release build, bind time alone. The last verdict's shapes (`r2.txt`):

| Shape | 81c765a8, whole process | base | tip |
|---|---|---|---|
| ORDER BY tower, 8 x 8, depth 20 | 27.77 s | 3.0 ms | 4.3 ms |
| the same, depth 21, the parser's last | | 4.7 ms | 3.8 ms |
| GROUP BY tower, depth 21 | | 6.1 ms | 5.5 ms |
| 40 x 40, 400 ORDER BY keys | 16.9 s | 0.98 s | 1.15 s |

By reading, no place retries, tries both orders or numbers a key twice: each step of
`Pairs::clause` passes a key; two siblings of one query meet once in the statement; `denies` and
`same_node` never both go into the subqueries; an entry's query is in one FROM list.
`check_target_list` compares every key with the entries, as at the base.

- **Random search.** 2,600 level templates of my own (seeds 31 to 34), one to three holes, ORDER BY
  and GROUP BY mixed, VALUES, set operations, FROM, NOT IN, templates alternating, repeats, each at
  two depths: 5,200 statements. No growth with depth against the base. The 80 with the worst ratio,
  measured again on one core with base and tip in turn: at most 1.5 times the base.
- **Bushy towers**, each level's list respelled with repeats, up to 1.7 MB: at most 2.2 times
  above 3 KB.
- **Many items crossed with many keys, alike but at the end**, FROM inside: up to 6 times the base
  (600 x 600 towers of depth 20: 1.2 s, 7.5 s). Accepted: the base stopped at the first entry's
  number. Without a FROM the base takes 5.8 s for the same shape, and 17.11 takes as long as the
  tip (300 x 300: 1.46 s, tip 1.7 s). It is D-9's price, and of no higher power.
- **One query's keys numbered against 800 of its own outputs**: 3.1 times, 77 ms. 17.11 does the
  same, and so does the base past 1,664 entries.
- **C-2s-F9, a finding.** A key over a VALUES list or a set operation written as a name in
  parentheses, `ORDER BY (column200)`, is looked up among the output names at every comparison:
  items x keys x (keys of the list x columns), where the base compares their sum.

  | VALUES of 200 columns, 200 such keys | bytes | base | tip | 17.11 |
  |---|---|---|---|---|
  | 100 x 100 | 0.6 MB | 0.9 s | 3.5 s | |
  | 200 x 200 | 1.3 MB | 2.4 s | 12.5 s | 1.2 s |
  | 400 x 400 | 2.6 MB | 7.1 s | 46.8 s | |
  | 400 x 400, names without parentheses | 2.3 MB | 4.8 s | 4.7 s | |

  The same over a set operation (3.4 s, 30.7 s). Keeping the place when the key is bound, eight
  lines in `bind_output_order`, gives the base's time (6.2 s for 400 x 400) and the same answers on
  my 160,000. Not a REWORK: no power of the depth, megabytes of an odd spelling, and the base is
  slow on such lists too. The card's "a subquery's keys are numbered once" is wider than the truth
  by this case.

## 2. The kept numbers

- **Reading.** `output` and `repeats` follow from one query's own keys and select list and from the
  table, compared with an empty map, so not from the pair at hand. A query is changed after its
  binding by `coerce_subquery_output`, set operations' and INSERT's coercions and lock marks. Each
  runs before an expression that is compared holds it, or changes only entries of the query's own
  FROM. `group_by` and `group_numbers` are built together and not changed. A clone copies a number
  with its tree. The entry D-5 takes out is never inside a node or key compared meanwhile.
- **Checked.** A build that numbers anew at each read and asserts the kept number, and compares the
  walk with the numbers as 17.11 defines them, ran on 1,163,947 statements: no assertion fired.
- Out of `==` and Debug is right. Of 89,305 bound statements each bound twice and cloned, 0 differ in
  `==` or Debug. `BoundStatement` is `Send`, `Sync` and unwind safe, by the compiler.

## 3. Equality

- **By reading**, 17.11's rule: a key is the first select list entry equal to it, an implicit cast
  aside, else the first added one, else new; one already in the clause is dropped whatever its sort;
  ORDER BY adds before GROUP BY. Two unequal new keys can be one entry only as the same output
  column, since an added entry is its expression.
- **160,000 pairs** (`gk.py`, seeds 60661 and 7717): lists reordered, repeated, respelled by
  position, name and expression, sorts changed, one or two levels, correlated, in SELECT, DISTINCT,
  VALUES, set operations, FROM and parentheses. 88,407 bind on 17.11.
- As written, 1,581 bind here and not there, all by C-2s-F10. With the parentheses taken off bare
  names, which is the same statement to 17.11: **0 held for one that differ**. 833 refused that run
  there, all 42702, C-2l-F3, older.
- Against 81c765a8, 817 answers change, all the VALUES repair, 0 away from 17.11.

## 4. The base's behaviour

- The earlier gates' 23 sets, 1,003,947 statements: 0 answers differ from 81c765a8, 0 panics.
- Mine: 0 panics. 25 that 17.11 and the base bind are refused here, and at 81c765a8: one writing has
  `ORDER BY (a)`, the other `ORDER BY a`, with the outer column in a FROM subquery or VALUES. These
  are outside the R3 list as written. **Ruled:** the same kind as R3 (the base did not look there),
  they fail closed, and go when C-2s-F10 is repaired. Two of two faults name the other one.
- Bound trees, the new fields aside: 90,195 that bind at both (19 sets), 0 others.

## 5. Mutants

- The ten owed rows each kill their mutant. With 5c3961af's code `t_subquery_twice` fails on the
  VALUES pair; with that pair taken out it does not end in 150 s.
- **Two gaps, the code being right.** BEFORE-OF-OTHER-SIDE reads the second list's earlier keys up to
  the first list's place, and holds two subqueries for one 1,871 times in my sets.
  SORT-DIFFERS-IS-FINAL refuses 4,001 that should bind. Rows in C-2s-F9.
- **OUTPUT-FORGOTTEN** is equivalent in answers: the number is a function of the query alone, and 0
  of 211,512 statements change. It costs 1.5 times at 400 keys.
- The other uncaught ones the implementer names are in code 5c3961af judged.

## 6. Stack, gate run, scope

- `parse::MIN_STACK`'s known worst is 2,357 KiB release and 8,440 debug, at base and tip. My towers
  of keys need at most 279 KiB release and 1,215 debug, 8 and 16 more than the base.
- Scaffold's `fresh-gate.sh` of bbdd3d4b, once: commit bec2e8f6, base bbdd3d4b, last line `GATE
  EXIT=0`. Stderr: `sh: 0: getcwd() failed`. Acceptance lines 1 to 11 pass.
- Every changed file is in Touch only.
- Not run: the implementer's 2.4 million saved statements and their 86 mutants as a set.

## Follow-ups

**C-2s-F9** (P; this card's; before C-5, with C-2m-F4 if that is sooner). `bind_output_order` keeps the
output column's place for a name in parentheses, as it does for a position or a bare name, so that
`Whole::keys` looks up nothing; a cost row on the shape of section 1. And two rows of
`t_subquery_twice`: `EXISTS (SELECT d FROM u GROUP BY d, d)` against `EXISTS (SELECT d FROM u GROUP BY
d, a, d)` is refused; `EXISTS (SELECT d FROM u ORDER BY u.a, a DESC)` against `.. ORDER BY u.a, a)`
binds.

**C-2s-F10** (P; predates the card; before C-5: it sorts by another column without an error). 17.11
drops parentheses, so `ORDER BY (a)` and `GROUP BY (a)` are the bare name. Here `(a)` is an
expression over the input. `SELECT d AS a FROM u ORDER BY (a)` sorts by `u.a`, there by `d`; `SELECT d
AS x FROM u ORDER BY (x)` is 42703 and runs there. One card with C-2s-F6, C-2l-F3 and C-2m-B.

**C-2s-F8** (P; from 5c3961af; no fault today; not before C-5). The card that admits a column alias
list, TABLESAMPLE, ONLY, LATERAL, a WITH, DISTINCT ON, aggregate ORDER BY or a window must extend
`Pairs` with it: `Rte.columns`, for one, is not compared, so two subqueries that differ only there
would be held for one.

Carried over: E-5 (IN list, BETWEEN and their written forms, `LIMIT '1'` and FETCH FIRST ROW ONLY are
one tree here) goes to C-2m-F3 and C-2m-F4; R3's list is C-2m-F4's, before C-5. C-2s-F5 closes with
this card.
