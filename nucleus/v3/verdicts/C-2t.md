Card: C-2t
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: nv3-C-2t-gate-1 (Claude Code session a3747a2f-6e18-4a27-b9e1-250b79d387ea, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code)
Date: 2026-12-22
Gate-exit: GATE EXIT=0
Commit: 558b69de33601e123d8c929e9fa5f795dec23eac
Mutants: GROUP-PAREN-UNREAD -> t_key_names, ORDER-PAREN-UNREAD -> t_key_names, OUTPUT-PAREN-UNREAD -> t_key_names, ONE-PAREN -> t_key_names, GROUP-OUTER-FIRST -> t_key_names, GROUP-OUTPUT-FIRST -> t_key_names, GROUP-NO-OUTWARD -> t_key_names, EQUAL-IS-AMBIGUOUS -> t_key_names, FIRST-OF-MANY -> t_key_names, SECOND-ONLY -> t_key_names, LAST-PLACE -> t_key_names, REMEMBERED-UNKNOWN -> t_key_rows, FOLDED-TWICE -> t_key_rows, VALUES-NO-OUTWARD -> t_key_names, VALUES-FIRST-OF-TWO -> t_key_names, PLACE-LOST -> t_key_rows, POSITION-ATTNO -> t_key_names, SORT-DIFFERS-IS-FINAL -> t_key_rows, BEFORE-OF-OTHER-SIDE -> t_key_rows, OUTER-OUTPUT-IS-OWN -> t_key_rows, SET-REFUSES-AT-ONCE -> t_key_rows, PLACE-IS-ATTNO -> t_key_rows, REFUSAL-FORGOTTEN -> t_key_rows, BARRIER-UNREAD -> t_limit_scope, GROUP-LOCAL-IS-LEVEL-0 -> t_key_names, TWICE-UNSEEN -> t_key_names, OUTER-OUTPUTS-FIRST-OF-TWO -> t_key_names, GROUP-AMBIGUOUS-WORDS -> t_key_names, INSERT-TARGET-READ -> t_bind_surface, ORDER-FOLDED-TWICE -> t_key_rows, SET-NAME-FOLDED-TWICE -> t_key_rows, NAMED-LATER-PLACE -> t_key_rows, OUTPUT-NAME-IGNORES-LAST -> t_key_names, VALUES-REFUSAL-WAITS -> UNCAUGHT (only the order of a staged 0A000 that 17.11 does not have)
Followups: C-2t-F3, C-2t-F4, C-2t-F5

The lookup of a key's name is 17.11's. In 1,688,248 random and enumerated statements, 525,913 of
which bind on 17.11, no key is another column than there. The ways left to a wrong column are older
than the card and lie before the lookup: which text is a name at all (C-2t-F2, C-2t-F3).
Evidence: `~/.cache/nv3-review/gate-C-2t/`.

## 1. How the column was compared

A probe and a tree reader of my own (`mz.rs`, `pgc.py`, `cmp.py`), stricter than the card's. Each
query's clause is matched at its own level. An output column is told by its number, and over a VALUES
list or a set operation by level and attribute number. A join's merged column is followed down to the
inputs on both sides. NOTICEs, output names and types and parameter types are compared too.

| Set | Asked | Bind on 17.11 | Wrong column, base -> tip | Binds here only, base -> tip | Refused here only, base -> tip |
|---|---|---|---|---|---|
| `k1` to `k4`, the card's | 408,208 | 124,785 | 5,619 -> 0 | 1,521 -> 0 | 10,752 -> 48 |
| `g1` to `g4`, the implementer's | 370,040 | 130,442 | 12,379 -> 0 | 12,018 -> 30 | 15,094 -> 18 |
| `w1` to `w4`, `f1`, mine | 910,000 | 270,686 | 29,334 -> 0 (below) | 5,891 -> 100 | 37,861 -> 5,099 |

The base's figures are higher than the card's because a key without its output number counts as wrong
here. 17.11's answers on `k` and `g` are the recorded files, `k`'s sha256 checked; on mine, a
container of this session. No panic anywhere.

My sets (`gen.py`, `genu.py`; seeds 1224001 to 1224003, 777001, 777002) hold what the others lack:
UPDATE, DELETE, RETURNING, ON CONFLICT; subqueries in JOIN ON, WHERE, HAVING, LIMIT and VALUES cells;
NATURAL joins and USING of two columns; one item and one name often twice; `f1` with unknown
constants and parameters in three items of five.

- **The 12 of `w1` that `cmp.py` prints as wrong** have a key like `v::varchar`: the same column,
  relabelled there, bare here. C-2u's D-7 gives the cast its node.
- **The 100:** 94 are `q.n` over a subquery with two columns `n`, 42702 there, the first of them here
  (**C-2o-F6**, before C-5); 2 are `ORDER BY v::varchar` over a set operation (C-2u); 4 are 42803
  `subquery uses ungrouped column` (C-2k-F7).
- **The 5,099** are staged forms and `text || integer`; most are column alias lists.

By reading, against `findTargetlistEntrySQL92` and `colNameToVar`: the order of the search, the
first-of-equals rule, the comparison of the items as they stand, and the aggregate check after the
output name is found are 17.11's.

**Every key found by the wrong column, or bound where 17.11 refuses, older ones too:**
1. System columns: C-2t-F2, as ruled.
2. `current_role`, `current_schema`, `system_user` and `U&"x"`: **C-2t-F3**, new.
3. `q.n` over two columns `n`: C-2o-F6.
4. `v::varchar`, `n::numeric`: C-2u.
5. A reserved word as a name (`SELECT d AS "end" .. ORDER BY (end)`, 42601 there): §8 O-7, C-2o-F1.
   It cannot take a wrong column, since 17.11 has no such statement.
6. DISTINCT compared after later keys: C-2t-F1.
7. An outer VALUES column past the 1,664th entry: **C-2t-F5**, new.

## 2. The two repairs: right

- **An outer VALUES list's column is not the set operation's own.** The reference must be of this
  body's level. Held in every nesting of `g4` and of my sets, two and three deep, through
  parentheses and casts, and where inner and outer have the same names.
- **A set operation refuses after its items.** 17.11's `transformSetOperationStmt` binds the whole
  clause and then counts the target list. I built the tip without the repair and compared both on
  1,478,248 statements: 6,447 answers differ, all 0A000 without it. With it 6,417 are 17.11's in
  full, 3 more have its SQLSTATE, and the other 27 name another fault than 17.11 both ways, 24 of
  them its 42702 for a name an entry has twice (A3). None binds, none moves away from 17.11.
- **Cost: 0.59 s is not the most.** It is keys x columns, linear in each:

  | 1,600 columns | bytes | base | tip |
  |---|---|---|---|
  | UNION, 40,000 keys `-c1` | 223 KB | 0.004 s, refused | 2.4 s, refused |
  | UNION, 200,000 keys `-c1` | 1.0 MB | 0.015 s, refused | 11.1 s, refused |
  | UNION, 40,000 keys `c1599::int4` | 543 KB | 2.2 s, binds | 3.0 s, binds |
  | VALUES, 40,000 keys `-column1` | 405 KB | 2.3 s, binds | 3.0 s, binds |

  **Ruled:** accepted. No new power: the base takes the same product for a statement that binds, or
  whose last key alone is refused. The product is one careless copy, older than the card
  (**C-2t-F4**).

## 3. `named`: right

It is filled only when the first item's type is known and every other of the name was the same
expression, so of the same type. `resolve_item`, the one place that changes an item, acts on unknown
types alone. So no remembered item can change. 0 faults in `g3` and in `f1`'s 150,000. Merged columns, wildcards,
two names of one item: 0 in all sets. A name not found or ambiguous is never remembered.

## 4. Places and numbers (D-5): right

- Every key over a VALUES list or set operation that is an output column was checked for `output`,
  `attno` = place + 1 and the name at that place, wherever it stands: 0 faults at the tip, over
  55,000 statements with one at the base. Keys inside expressions and nested subqueries are compared by
  level and number: 0 faults.
- 4,725 pairs of key lists over VALUES, set operations and SELECT, each list against each, under
  DISTINCT with ORDER BY: every one binds or is 42P10 as on 17.11 (base: 653 do not).
- **For C-5** (as at the base): under INSERT the rows of a VALUES list are converted in place and the
  key keeps its first type, as `OrderKey::SelectItem.ty` does. `INSERT INTO t (b) VALUES (10), (9)
  ORDER BY 1` sorts as int4 over cells that are text already.

## 5. Must be zero

- **Panics:** 0 of all the above and of the 2,467,921 saved statements.
- **Saved statements**, base against tip: the implementer's 13 change their answer, the same ones.
  10,094 more change only in a key's number or place. All 10,107 asked on 17.11: 0 by another column.
- **The implementer's 20 and 10:** read one by one. All are a FULL join's merged `a` beside
  `coalesce(p.a, q.a) AS a`, the ruled kind. 8 are in both lists. **E1's 10** are C-2t-F1's.
- **Mine: 24 of 910,000, outside the ruled exception as written.** In each the base gave 17.11's
  answer by accident: its own fault at the name hid a second one, older and elsewhere, which now
  shows. The key is right in all 24.

  | Count | What was hidden | Alone, at the base |
  |---|---|---|
  | 15 (4 bind) | `q.n` over two columns `n` is taken for the first | binds as well: C-2o-F6 |
  | 6 | the grouping check runs before LIMIT is bound | the same: C-2k-F4, order of faults |
  | 2 | a set operation's 42804 for a later column comes before 42P08 for a parameter | the same: C-2k-F4 |
  | 1 | `integer \|\| text` is 42883 | the same |

  Five hand-written pairs, `v AS x, v::varchar AS x`, are of the ruled kind (`same_as` holds one,
  17.11 two) and C-2u's.

  **Ruled:** Work 4's "must be 0" is wider than the truth. It asks the card to answer for faults it
  uncovers; the code of the card is right. Not a reason to reject, and not to be pinned by a row.

## 6. Cost and stack

`cost.py` and `cost3.py`, release, one core, no build running. C-2s-F9's shapes: 400 x 400 27.3 -> 2.9 s,
200 x 200 with `::int4` 8.7 -> 2.0 s. 40,000 names over 1,600 items: 0.135 -> 0.032 s in ORDER BY,
0.145 -> 0.036 s in GROUP BY. 1,600 equal items under 40,000 names 0.23 s, of 100 operators 2.9 s
(the base compares them to refuse: 2.8 s). 40,000 outer names past 200 joins 0.066 -> 0.114 s.
Statements the base bound cost at most 1.7 times as much, none a higher power.

Stack: `parse::MIN_STACK`'s known worst is 2,357 KiB release and 8,440 debug, at base and tip. Towers
of keys: at most 287 KiB release and 1,199 debug, 8 and 16 over the base. A tower of
set operations that the base left at the first item (39 and 263) now needs 207 and 895.

## 7. Gate run, scope, mutants

- Scaffold's `fresh-gate.sh` of 72d20450, once: `commit 558b69de..`, `base
  72d2045060bb5a01cdca32d36acef7fdd5d0ea31`, last line `GATE EXIT=0`. Stderr: `sh: 0: getcwd()
  failed`. The enforcement tests were skipped by the script, no scripts/ or tools/ change.
- Acceptance lines 9, 10 and 11 run here and pass. Lines 1 to 8 were not run as written: `gate.sh`
  covers build, suite, lints, wasm32 and API, and every release build of the crate here ran under the cap.
- Changed files are in Touch only. No existing test line is changed. No `unsafe`, no non-test
  `unwrap`, `expect` or `panic!`.
- Mutants: a fresh extract each, `bind_surface`, a pristine pass before and after. 33 of 34 caught:
  the card's 19, the implementer's 2, 12 of my 13. The one uncaught passes the whole suite.

NIT: `SortKey.output`'s doc says "when it was written as a position or a name"; a cast that changes
nothing keeps its place too. `statement.rs` is outside Touch only: for C-2u.

## Follow-ups

**C-2t-F3** (P; the fault predates the card; before C-5: a wrong column without an error). The parser
gives `current_role`, `current_schema` and `system_user` as plain identifiers, and `U&"x"` as `u &
"x"`. So `SELECT d AS "current_role", a FROM u ORDER BY current_role` sorts by `d`, where 17.11 sorts
by the function's value, and `SELECT 1 FROM (SELECT 1 AS u, 2 AS x) s ORDER BY U&"x"` sorts by `u & x`
and there by `x`. The same in GROUP BY, in a select list and anywhere a column is read. Through this
card `ORDER BY (current_role)` does as the bare word did; the base gave it 42703. Until they are
supported the unquoted words and `U&"` are to be refused with 0A000, before any lookup. One card with
C-2t-F2, and with §8 O-7's reserved words if it is cheap.

**C-2t-F4** (P; predates the card; not before C-5). `bind_output_order` copies the body's output
columns, names and all, into a new level for every item that is an expression or an outer name: keys x
columns. Open the level once for the clause. A cost row: 1,600 columns, 40,000 keys, for VALUES and
for a set operation.

**C-2t-F5** (P; predates the card; not before C-5). `check_target_list` takes every reference with
entry `usize::MAX` for the body's own output. An outer VALUES list's column is not: `VALUES (1, 2)
ORDER BY EXISTS (SELECT <1,664 items> FROM u ORDER BY column2)` binds, 54011 on 17.11. The same test of
the level as in `bind_output_order` mends it.

To C-2k-F4's row, order of faults: section 5's two causes. To C-2o-F6's row: it also hides behind a
key's name.
