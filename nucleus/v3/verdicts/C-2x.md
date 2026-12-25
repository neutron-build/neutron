Card: C-2x
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: C-2x first gate (Claude Code session 0c9aefcc-dff1-45f0-809f-d57fc59be645, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card, its prototype nor the code)
Date: 2026-12-25
Gate-exit: GATE EXIT=0
Commit: 6be0b89ee906316963750849e64e719718bef5df
Mutants: SYSTEM-ONE-MISSING -> t_system_columns, SYSTEM-BARE-UNSEEN -> t_system_columns, SYSTEM-QUALIFIED-UNSEEN -> t_system_columns, SYSTEM-OF-A-SUBQUERY -> t_system_columns, SYSTEM-OF-THE-INSERT-TARGET -> t_system_columns, SYSTEM-NOT-COUNTED -> t_system_columns, SYSTEM-OUTER-HINT -> t_system_columns, SYSTEM-DETAIL-LOST -> t_system_columns, SYSTEM-SET -> t_system_columns, SYSTEM-CONFLICT -> t_system_columns, TWICE-THE-FIRST -> t_name_twice, WORD-MISSING -> t_name_words, VALUE-WORD-MISSING -> t_name_words, WORD-CASE -> t_name_words, WORD-QUOTED -> t_name_words, QUALIFIER-UNCHECKED -> t_name_words, LAST-PART-CHECKED -> t_name_words, ALIAS-UNCHECKED -> t_name_words, RELATION-UNCHECKED -> t_name_words, FROM-WORD -> t_name_words, CONFLICT-UNCHECKED -> t_name_words, DEFAULT-REFUSED -> t_name_words, DISTINCT-EMPTY -> t_name_words, U-AMPERSAND -> t_name_words, U-AMPERSAND-SPACED -> t_name_words, EMPTY-NAME -> t_name_words, DISTINCT-LATE -> t_distinct_keys, DISTINCT-EARLY -> t_distinct_keys, OWN-KEY-LAST-ONLY -> t_distinct_keys, OWN-PREFIX-QUOTED -> t_name_words, OWN-FUNCTION-NAME-CHECKED -> t_parse_words, OWN-FROM-WORD-QUALIFIED -> t_name_words, OWN-VALUES-DEFAULT-REFUSED -> t_name_words, OWN-SYSTEM-OUTER-LEVEL -> t_system_columns, OWN-ARBITER-WORD-NAME -> t_name_words, OWN-TWICE-SAME-SOURCE -> UNCAUGHT, OWN-DISTINCT-OUTER-HAS -> UNCAUGHT, G-SCHEMA-NO-RELATION -> t_system_columns, G-WORD-OF-C -> UNCAUGHT, G-WORD-OF-C-2 -> UNCAUGHT, G-ELSEWHERE-ANY -> UNCAUGHT, G-DEFAULT-ROW -> UNCAUGHT, G-UNLISTED-FIRST -> t_distinct_keys, G-LISTED-UNSETS -> t_distinct_keys, G-SYSTEM-BEFORE-OUTER -> t_system_columns, G-EMPTY-FIRST -> t_name_words, G-VALUE-WORD-TABLE-QUOTED -> t_name_words, G-TWICE-SUBQUERY-ONLY -> t_name_twice
Followups: C-2x-F2, C-2x-F3

The names are read as 17.11 reads them, or refused. No statement was found that the card makes bind to
another column, table or type. The source at the tip is `c2x.diff` on the base, byte for byte.
Evidence: `~/.cache/nv3-review/gate-C-2x/` (NOTES.md, `gen*.py`, `set/`, `out/`, `log/`).

## The points asked

1. **What is read.** 290,965 statements of the gate's own, 17.11 asked first; trees compared by table and
   column (`trc.py`, `trd.py`).

   | Set | Statements | Bind here, refused there: base -> tip | Both bind: another column read |
   |---|---|---|---|
   | g1: the card's hunt list by templates (system names in 31 FROM lists, 13 spellings, 16 places, and in DML; every keyword in 54 places; 51 forms round `U&"x"` and `""`; two of a name beside joins and USING; DISTINCT keys) | 150,502 | 7,222 -> 48 | 0 |
   | g2, g4: random, the implementer's generators, new seeds 20261225 and 20261227 | 80,000 | 40 -> 0 | 0 |
   | g3: one token replaced, seed 20261226 | 40,000 | 374 -> 42 | 0 |
   | g5: null tests in chains, typed literals (point 3) | 20,463 | 2,934 -> 2,934 | 0 |

   No panic. No statement binds at the tip that did not at the base, and none that both bind has another
   tree. What is left of g1 and g3 is open point 2 (a word as an alias without AS), a NOT NULL chain of
   point 3, and the test double's `time '1'`, `timestamp '1'` and `pg_catalog.integer(1)` (open point 3).
   Trees that differ from 17.11's do so by a repeated sort or group key, a FULL JOIN's merged column
   written as its COALESCE, and the casts of an INSERT's list: known forms, no other column.
2. **Answers that were 17.11's and are not now.** All 12,557 of the implementer's sets, by class, and those
   of g1 to g4 (4,709). Every one is now one of the card's own 0A000 (system columns, `U&"…"`, a value
   word, a function in FROM) or, for a word such as DEFAULT, 42601. Nearly all are refused by 17.11 for
   another fault, met later here; some 1,000 are `U&"…"` with an invalid escape, 42601 there. The valid
   ones: in his sets 83 `GROUP BY ctid`, nearly all in a FROM subquery, where the base read the key wrongly and the
   trees do not show it, and 4 with `U&"x"`. Valid statements newly refused in g1 to g4: system columns, value words and `U&"…"`,
   nothing else. No class is a defect.
3. **The finding outside the card gives no wrong value.** Of g5, 6,232 statements bind on both sides, with
   equal trees; 2,934 bind here alone, at the base as well. A chain nests as it is written, `(x IS NULL) IS
   NOT NULL`, and no text that 17.11 accepts is read otherwise. The class is wider than reported: any chain
   of the null tests that 17.11's grammar refuses, and **`type ARRAY '…'` for each of the 13 type names
   that bound (`date`, `int4`, `text`, `numeric(5,2)`, …), not INTERVAL alone.** Row C-2x-F1 should say so.
4. **Mutants.** The card's 28, each on a fresh extract with a clean pristine run before and after: all
   caught by the test the card names. OWN-DISTINCT-OUTER-HAS is equivalent: `unlisted` is read once, under
   `if distinct`. OWN-TWICE-SAME-SOURCE is equivalent: only `simple_item` makes a `NamedInput`, and its
   columns are one entry's, each with its own `attno`. Of the gate's 11, four survive the whole suite but
   the privilege binaries, which were not run on them; the code is right in all four (F3).
5. **Cost and stack.** Ten shapes, least of 3 to 5 by turns, on the implementer's release binaries: 1,600
   items `q.name` 0.249 -> 0.269 s, 1,600 bare names 0.0186 -> 0.0180, 100,000 quoted names 2.83 -> 2.75,
   1,600 DISTINCT keys not in the list 0.063 -> 0.065, 50,000 rows of DEFAULT 0.059 -> 0.064; the rest alike.
   Within what the shared host moves. Stack equal to 8 KiB on the five shapes that bind.
   **Scope:** six files, all in Touch only; no `unsafe`, `unwrap`, `expect` or panic added outside tests.
   **Acceptance** on a fresh clone at the tip itself: lines 1 to 7
   and 9 to 11 pass (line 2: 12 result lines, 54 of 54 passed; line 3: 27 passed; line 4: 4 passed). **Line 8
   passes twice (293 s, and 80 s with the dependencies built) and failed three times** with rc=124, the
   line's own 300 s limit. The cause is the host: load averages of 104 to 129 were read beside those runs, on
   16 cores. It is not the card: with the dependencies built the line costs 59 s of CPU at the tip, 58 and 54 s
   at the base; the 293 s run (404 s of CPU) also finished compiling `sqlparser`.
6. **The gate run:** the scaffold's fresh-gate.sh, taken at dd2cf7325620c4c15815032b4ff634c8daca9bf1.
   `fresh-gate: base dd2cf7325620c4c15815032b4ff634c8daca9bf1`; last line `GATE EXIT=0`. It is the third run:
   a restart of the T3 server killed the first two within minutes, with no failure and no `GATE EXIT`; the
   third used their target directory.

**The repair of C-2w meets no hunk of this card.** C-2x changes neither `priv.rs` nor `statement.rs`, and no
node of the bound tree. `git merge-tree` of the tip and 59ff2a81 (C-2w's verdict; no repair was there yet)
is clean.

NIT: `UPDATE u SET ctid = 1` is `not supported yet: system columns`; when storage has them it must become
17.11's `cannot assign to system column "ctid"`, also 0A000.

## Follow-ups

**C-2x-F2** (not before C-5: both sides refuse, and the base did the same). Where a name is not found, 17.11
looks through every range-table entry for the DETAIL, also those the place cannot reach, and one that has
the name twice makes it 42702. Here it is 42703: `SELECT (SELECT q.a FROM (SELECT 1 AS zz) q) FROM (SELECT
1 AS a, 2 AS a) q`; `SELECT 1 FROM (SELECT 1 AS a, 2 AS a) q, (SELECT a) s`.

**C-2x-F3** (tests only; before the next change to `NO_NAME`, `column_elsewhere`, the VALUES check of
`check_set_expr` or the parser's pin). Rows for four wrong programs that the suite passes, 17.11's answers in
`out/g7.pg.gz`:
- `values` or `between` put in `NO_NAME`: `SELECT values + between FROM (SELECT 1 AS values, 2 AS between) s`
  binds. Better, all 77 words of category C and those of U as a column's name.
- `column_elsewhere` true for a system name of any input: `SELECT (SELECT x.ctid FROM (SELECT 1 AS a) x) FROM
  (SELECT 1 AS a) x` is 42703 without a DETAIL.
- A VALUES row with a DEFAULT in it not checked: `INSERT INTO u VALUES (DEFAULT, analyse)` is 42601.

**Not run:** the 2,467,921 saved statements; the implementer's sets on a build of the gate's own
(his saved answers were read); privilege binaries on the surviving mutants. A build of the base by
the gate: the base answers are of the implementer's binary; for the tip the gate's own debug build gives the
same answers as his, byte for byte, on g1 to g5.
