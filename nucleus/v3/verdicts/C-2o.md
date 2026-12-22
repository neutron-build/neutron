Card: C-2o
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: nv3-C-2o-regate-1 (Claude Code session d77ed5ab-3a7f-495e-aa67-e2297c4f1e5f, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card, the code nor the first verdict)
Date: 2026-12-22
Gate-exit: GATE EXIT=0
Commit: 8954eebc541430912b475bc1ab8edc6975222069
Mutants: 1 NESTED-IGNORED -> t_surface_dropped and t_surface_parenthesized, 2 ROW-WORD-DROPPED -> t_surface_dropped, 3 BRACKET-DROPPED -> t_surface_dropped, 4 BRACKET-REFUSED-INSIDE -> t_surface_dropped, 5 BRACKET-ELEMENTS-SKIPPED -> t_surface_dropped, 6 INTO-DROPPED -> t_surface_dropped, 7 JOIN-CONDITION-DROPPED -> t_surface_dropped, 8 OUTER-JOIN-CONDITION-DROPPED -> t_surface_dropped, 9 CROSS-JOIN-REFUSED -> t_bind_names and t_surface_dropped, 10 UPDATE-DERIVED-TARGET -> t_surface_dropped, 11 DELETE-DERIVED-TARGET -> t_surface_dropped, 12 LIMIT-AND-FETCH -> t_parse_words and t_surface_dropped, 13 STAR-WITH-ARGUMENTS -> t_surface_dropped, 14 STAR-WITH-DISTINCT -> t_surface_dropped, 15 STAR-COMMA -> t_surface_dropped, 16 COUNT-EMPTY -> t_surface_dropped, 17 COUNT-EMPTY-LATE -> t_surface_dropped, 18 STAR-ON-FUNCTION -> t_surface_dropped, 19 DISTINCT-ON-FUNCTION -> t_surface_dropped, 20 DISTINCT-ON-CAST -> t_surface_dropped, 21 COALESCE-DISTINCT -> t_surface_dropped, 22 COALESCE-EMPTY -> t_surface_dropped, 23 END-STOPS -> t_parse_words, 24 LIMIT-ALL-DROPPED -> t_parse_words, 25 LIMIT-ALL-ANY-FOLLOWER -> t_parse_words, 26 LOCAL-KEYWORD -> t_parse_words, 27 FILTER-KEYWORD -> t_parse_words, 28 ISNULL-ALIAS -> t_parse_words, 29 ISNULL-AFTER-AS -> t_parse_words, 30 ISNULL-CALL -> t_parse_words, 31 QUOTED-WORDS -> t_parse_words, 32 CATEGORY-BY-LIST-INDEX -> t_resolve_unknown_right, 33 CONFLICT-ENDS -> t_resolve_unknown_right, G1 PREFERRED-TYPE-IGNORED -> t_bind_names, G2 WORD-AFTER-PERIOD-KEEPS-KEYWORD -> t_parse_words, G3 INTERVAL-PRECISION-AFTER-ACCEPTED -> t_surface_dropped, G4 UPDATE-KEYWORD-ANYWHERE -> t_parse_words, G5 FILTER-PAREN-WITHOUT-WHERE -> t_parse_words, G6 LOCAL-NOT-FOLDED -> t_parse_words, G7 LIMIT-ALL-BEFORE-PAREN-LEFT -> t_parse_words, G8 USING-NOT-IN-LIST -> t_parse_words, G9 STAGED-FORMS-ON-REWRITTEN-TOKENS -> UNCAUGHT, G11 NONE-LEFT-IS-NOT-FOUND -> UNCAUGHT, G12 ISNULL-AFTER-OPERATOR -> t_parse_words, G13 NEIGHBOUR-NOT-ACROSS-WHITESPACE -> t_parse_words and t_bind_surface, G14 ISNULL-BEFORE-STRING -> t_parse_words, G15 CONFLICT-SKIPS-ONLY-ITS-POSITION -> UNCAUGHT, R1 GLOBAL-KEEPS-KEYWORD -> t_parse_words, R2 GLOBAL-BEFORE-A-JOIN -> t_parse_words, R3 GLOBAL-BEFORE-WHERE -> t_parse_words, R4 PRECISION-DROPPED -> t_parse_words, R5 FIELDS-ACCEPTED -> t_parse_words, R6 FIELD-AFTER-CONSTANT-ACCEPTED -> t_parse_words, R7 TO-FIELD-NOT-READ -> t_parse_words, R8a YEAR-NO-FIELD -> t_parse_words, R8b MONTH-NO-FIELD -> t_parse_words, R8c DAY-NO-FIELD -> t_parse_words, R8d HOUR-NO-FIELD -> t_parse_words, R8e MINUTE-NO-FIELD -> t_parse_words, R8f SECOND-NO-FIELD -> t_parse_words, R9 PRECISION-AFTER-FIELD-NOT-READ -> t_parse_words, R10 ONLY-PLAIN-CONSTANTS -> t_parse_words, R11 INTERVAL-AFTER-PERIOD -> t_parse_words, R12 PRECISION-REFUSED -> t_parse_words, R13 CAST-TO-ANOTHER-TYPE -> t_parse_words, H1 CAST-COMMA-FOR-AS -> t_parse_words, H2 CONSTANT-LEFT-IN-PLACE -> t_parse_words, H3 REFUSED-NOT-FOLDED -> t_parse_words, H4 INTERVAL-ONLY-FIRST -> t_parse_words, H5 SECOND-AFTER-CONSTANT-ACCEPTED -> t_parse_words, H6 DOLLAR-CONSTANT-NOT-READ -> t_parse_words, H7 CAST-ENDS-THE-TOKENS -> t_parse_words, H8 FIRST-CAST-ONLY -> t_parse_words, H9 GLOBAL-AFTER-PAREN-KEEPS-KEYWORD -> UNCAUGHT, H10 GLOBAL-AFTER-PERIOD-OR-AS-NOT-FOLDED -> UNCAUGHT, H11 ANY-TOKEN-AFTER-TO -> UNCAUGHT, H12 ANY-TOKEN-AS-PRECISION -> UNCAUGHT
Followups: C-2o-F1, C-2o-F2, C-2o-F3, C-2o-F4, C-2o-F5, C-2o-F6, C-2o-F7, C-2o-F8, C-2o-F9, C-2o-F10

## Summary

RW-1 and RW-2 are closed, and nothing that was right at the base or at 825ca11b
was lost by the rework. GLOBAL is a plain name in every place a name can stand,
and `INTERVAL (p) 'c'` binds to the tree of `'c'::interval(p)`. One entry of the
implementer's list is wrong: the parentheses of `ANY (subquery)` are not a
harmless spelling (F9). It is the defect class of F5, predates the card, and does
not block the merge; it does block C-5.

## History

- **First gate, REWORK** (verdict b1f38efd on 825ca11b, session
  nv3-C-2o-gate-1). It judged the card's first five commits right and found two
  parts of a statement that still vanished: GLOBAL after a table item (RW-1) and a
  precision or fields between INTERVAL and its constant (RW-2).
- **Rework 1:** 6c25b5a9 (`parse.rs`, rows in `tests/bind_surface.rs`) and
  8954eebc (the header of `surface.rs`, the first gate's NIT).
- **This gate** judged the rework in full and the rest only where the rework
  touches it. What rests on the first gate alone is marked so below.

## The rework

**1. The list of swallowed tokens.** I read the pin's functions for table items,
joins, INSERT, UPDATE, DELETE, ON CONFLICT, set operations, types, intervals, calls
and literals in full, and most of the expression parser. No place is missing. One
verdict is wrong:

- **parser/mod.rs:4083-4096, "the parentheses of ANY and ALL: harmless".** For
  `x = ANY (SELECT ...)` the pin steps back to the `(` and parses the right side as
  an expression, so what follows the `)` goes inside the ANY. `ANY (q)::t` and
  `ANY ((q)::t)` are one tree.

  | statement | 17.11 | tip, 825ca11b and base |
  |---|---|---|
  | `SELECT 'a' = ANY (SELECT b FROM t)::text::text[]` | text[] | boolean |
  | `SELECT 1 = ANY (SELECT ARRAY[1,2])::int4[]` | 42883 | binds |
  | `SELECT a = ANY (SELECT a FROM u) || 'x' FROM t` | text | 42883 |
  | `SELECT 'a' = ANY (SELECT b FROM t)::text` | text | 0A000 |

  **Ruling: a follow-up (F9), not a rework.** The words are all in the tree and
  their grouping is wrong, as in F5, which the first gate kept as a follow-up though
  a DELETE there removes other rows. Here it binds silently only through a cast to an
  array type; every other operator tried is refused. By reasoning, not by
  execution, I found no such statement where 17.11 returns a row that this tree
  would not: its cast of `true` or `false` to an array fails at run time.

The one-token sweep (1,084,776 statements) agrees with the rest of the list: the
inserts and deletions that leave the bound tree as it was are the ones RESULT names.

**2. RW-1 and RW-2 on 17.11.** 15,425 statements of my own.
- GLOBAL: 172 statement shapes (alias, table, column, function, type, after a period,
  before each join kind, in each clause and statement kind) in 7 spellings. The
  unquoted ones give the tree of `"global"` in all 172; error texts differ only in
  the quoted word and its column.
- INTERVAL: 27 texts in the parentheses, 23 field forms, 31 kinds of constant, 22
  followers, and 109 places. In 98 places `INTERVAL (0) '1'` equals `'1'::interval(0)`
  in tree, name and type; the other 11 are places where the two spellings differ in
  17.11's grammar too, or are refused.
- Names and types with typmod: 28 of 29 statements equal 17.11's `\gdesc`, precision 0
  to 6, and 7, 99 and 2147483647 lowered to 6. The other is F10.
- `$1`, N, B and X constants, a column, NULL and an expression after `INTERVAL (0)`
  are refused, 0A000 or 42601 (42601 there, or 42703 for a column named interval).
  Text that is no interval (`INTERVAL (0) 'x'`) binds, as `INTERVAL 'x'` does (F1).
- Several statements in one string bind as each alone does, 8 of 8.
- On 17.11 the DELETE with the alias removes 1 of 2 rows, the DELETE with `INTERVAL
  (0) '0.4 seconds'` none. The bound trees now say the same.

**3. Deviation 1.** `CREATE GLOBAL TEMPORARY TABLE` is 42601 and was 0A000. The binder
takes no CREATE, so nothing bound is lost. I am content with the queue note. The DDL
card must keep GLOBAL a keyword after CREATE and have a row for it.

**4. Must be zero: 0.** 2,732,708 statements at the base, 825ca11b and the tip: the
first gate's sets, the implementer's, and mine. No panic at the tip (72 at the base),
no violation in the record check.
- The rework changed 6,692 distinct statements, each with an unquoted GLOBAL or an
  INTERVAL. On 17.11: 6,525 agree in outcome, SQLSTATE and types; 25 are refused by both
  with another SQLSTATE; 46 run there and are refused here, as they were at 825ca11b;
  96 bind here and not there, all of F1's class (constants not input-checked, `3L`, a
  precision past int4, `TO` as a bare label) but two chains past 17.11's stack limit.
- Against the base, 22,635 distinct changed. 17.11 and the base alike, the tip
  otherwise: 233, all from before the rework: 30 `END` as a bare label and 203 of the
  ruled D-1 group. Against 825ca11b: 0.

**5. Mutants.** Fresh extracts, the crate's whole suite; the unchanged source passed
before and after (32 of 32). Run here: 23 to 31, G3, G6, G13, R1 to R13 (18): all 30
killed. Of my 12 (H), 8 are killed. H9 and H10 change answers and no row sees them (F7).
H11 and H12 change only the text of a 42601 in 6,097 statements. A thirteenth edit of
mine changed nothing and is not counted. 1 to 22, 32, 33 and the other G rows are the
first gate's, on functions the rework did not touch.

## Kept from the first gate (825ca11b)

Its rulings stand: `surface.rs` read whole against the pin, with a field added to
three structs stopping the build; the token pass does not change quoted words,
strings or staged forms; D-6's 34,000 calls answer as 17.11 but for 168 unchanged
42725; parameter types and relation entries are the same where base and tip both
bind; nesting is 54001 from 47 parentheses. `END` as a bare label (OP-2) and the
D-1 group stay the two ruled exceptions.

## Gate runs

`fresh-gate.sh` from the scaffold, on 8954eebc: base
4814dad612ee6bdefe3465aa992a29f3b1a37ad7, checks passed (5210 files hashed), rc 0,
last line `GATE EXIT=0`. `enforcement-tests` was skipped by the gate itself (no
`scripts/` or `tools/` change). Acceptance lines 1 to 11: rc 0 each, line 8 under
`ulimit -v 10485760` and `timeout 300`. Line 12 (`gate.sh`) was not run apart; the
fresh gate is that run. Scope: the rework changed three files, all allowed.

## Follow-ups (all predate the card but where said)

- **C-2o-F1 (P, not before C-5).** Forms bound here that 17.11 refuses; the card has
  the list. Added by the first gate: string constants as names, `'x'::text()`. By the
  rework: `varchar(3L)`, `INTERVAL (3L) '1'`, `int4 ARRAY[]`, a precision past int4. By
  me: `INTERVAL (0) '1' TO`, 0A000 before the rework, as `SELECT 1 TO` binds. With it, for
  the DDL card: `CREATE GLOBAL TEMPORARY TABLE` (point 3; an effect of this card).
- **C-2o-F2 (S).** Small wrong texts and names; the list is in the card. Added:
  `a = ANY (VALUES (1))` is 42883 `function values(integer)`.
- **C-2o-F3 (S).** Spec text: the token pass, with GLOBAL and INTERVAL now, ISNULL, D-4's
  42601 forms, step e's conflict.
- **C-2o-F4 (P, not before C-5).** From the implementer: unknown relation names print
  unfolded; `true || 'x'`, `GROUP BY DISTINCT a`, `GROUP BY ALL a` and `AT LOCAL` are
  refused and run on 17.11.
- **C-2o-F5 (P, before C-5).** First gate: `NOT EXISTS (q) IS NULL` and `-a ^ 2` bind in
  the wrong order, silently; a DELETE with the first removes 2 of 2 rows on 17.11 and
  none here.
- **C-2o-F6 (P, before C-5).** First gate: an ambiguous qualified name over a derived
  table binds to the first column; 17.11 is 42702.
- **C-2o-F7 (S, tests only).** First gate: rows for G11 and G15. Added: H9, a row such as
  `SELECT global.a FROM (SELECT 1 AS a) GLOBAL`; H10, the text of `relation
  "public.global" does not exist` for `public.GLOBAL`.
- **C-2o-F8 (P, not before C-5).** First gate: a chain of set operations binds in
  quadratic time.
- **C-2o-F9 (P, new, BEFORE C-5, with F5).** What follows `ANY (subquery)`, `ALL` or
  `SOME` binds inside it (point 1). It must be closed before `||` over arrays is
  supported, which would make more of it silent. One way, not tried: the token pass
  doubles the parentheses, since the pin parses `ANY ((SELECT ...))` to the closing one.
  The card for F5 and F9 should compare operator grouping with 17.11 as a sweep, not
  only these cases.
- **C-2o-F10 (P, new, not before C-5).** A cast to the same type without a modifier is
  dropped: `1::numeric(5,2)::numeric` is described as numeric(5,2), 17.11 says numeric;
  the same for varchar and interval, at the base too. `same_type` in `bind/coerce.rs`
  returns the operand. I saw only the result's typmod differ.

Evidence: ~/.cache/nv3-review/regate-C-2o/; the first gate's: ~/.cache/nv3-review/gate-C-2o/.
