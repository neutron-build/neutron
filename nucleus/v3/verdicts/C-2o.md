Card: C-2o
Class: core
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: nv3-C-2o-gate-1 (Claude Code session fcbe540f-85c5-4593-b756-4fbe608503c9, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code)
Date: 2026-12-21
Gate-exit: GATE EXIT=0
Commit: 825ca11baef8a2b8c1dd9926cb1ab83b717e3fec
Mutants: 1 NESTED-IGNORED -> t_surface_dropped and t_surface_parenthesized, 2 ROW-WORD-DROPPED -> t_surface_dropped, 3 BRACKET-DROPPED -> t_surface_dropped, 4 BRACKET-REFUSED-INSIDE -> t_surface_dropped, 5 BRACKET-ELEMENTS-SKIPPED -> t_surface_dropped, 6 INTO-DROPPED -> t_surface_dropped, 7 JOIN-CONDITION-DROPPED -> t_surface_dropped, 8 OUTER-JOIN-CONDITION-DROPPED -> t_surface_dropped, 9 CROSS-JOIN-REFUSED -> t_bind_names and t_surface_dropped, 10 UPDATE-DERIVED-TARGET -> t_surface_dropped, 11 DELETE-DERIVED-TARGET -> t_surface_dropped, 12 LIMIT-AND-FETCH -> t_parse_words and t_surface_dropped, 13 STAR-WITH-ARGUMENTS -> t_surface_dropped, 14 STAR-WITH-DISTINCT -> t_surface_dropped, 15 STAR-COMMA -> t_surface_dropped, 16 COUNT-EMPTY -> t_surface_dropped, 17 COUNT-EMPTY-LATE -> t_surface_dropped, 18 STAR-ON-FUNCTION -> t_surface_dropped, 19 DISTINCT-ON-FUNCTION -> t_surface_dropped, 20 DISTINCT-ON-CAST -> t_surface_dropped, 21 COALESCE-DISTINCT -> t_surface_dropped, 22 COALESCE-EMPTY -> t_surface_dropped, 23 END-STOPS -> t_parse_words, 24 LIMIT-ALL-DROPPED -> t_parse_words, 25 LIMIT-ALL-ANY-FOLLOWER -> t_parse_words, 26 LOCAL-KEYWORD -> t_parse_words, 27 FILTER-KEYWORD -> t_parse_words, 28 ISNULL-ALIAS -> t_parse_words, 29 ISNULL-AFTER-AS -> t_parse_words, 30 ISNULL-CALL -> t_parse_words, 31 QUOTED-WORDS -> t_parse_words, 32 CATEGORY-BY-LIST-INDEX -> t_resolve_unknown_right, 33 CONFLICT-ENDS -> t_resolve_unknown_right, G1 PREFERRED-TYPE-IGNORED -> t_bind_names, G2 WORD-AFTER-PERIOD-KEEPS-KEYWORD -> t_parse_words, G3 INTERVAL-PRECISION-AFTER-ACCEPTED -> t_surface_dropped, G4 UPDATE-KEYWORD-ANYWHERE -> t_parse_words, G5 FILTER-PAREN-WITHOUT-WHERE -> t_parse_words, G6 LOCAL-NOT-FOLDED -> t_parse_words, G7 LIMIT-ALL-BEFORE-PAREN-LEFT -> t_parse_words, G8 USING-NOT-IN-LIST -> t_parse_words, G9 STAGED-FORMS-ON-REWRITTEN-TOKENS -> UNCAUGHT, G11 NONE-LEFT-IS-NOT-FOUND -> UNCAUGHT, G12 ISNULL-AFTER-OPERATOR -> t_parse_words, G13 NEIGHBOUR-NOT-ACROSS-WHITESPACE -> t_parse_words and t_bind_surface, G14 ISNULL-BEFORE-STRING -> t_parse_words, G15 CONFLICT-SKIPS-ONLY-ITS-POSITION -> UNCAUGHT
Followups: C-2o-F5, C-2o-F6, C-2o-F7, C-2o-F8

## Summary

What the five commits do is right: no statement that 17.11 and the base bind
alike changes outside the two ruled groups, nothing panics, and all 33 mutants
of the card are killed. But two parts of a statement still vanish without a
word, and one of them makes a DELETE remove every row where 17.11 removes one.
That is the card's own Goal and its defect class (hunt list item 4). Both come
from the base and from the pin; both belong in the pass this card adds for "the
words the pin reads and drops". RW-1's fix is one condition.

## Rework

**RW-1. `GLOBAL` after a table item is dropped (D-3).** The pin's `parse_joins`
(parser/mod.rs:17184) takes GLOBAL before it looks for a join, and stops without
it when no join follows. 17.11 reads it as an alias, or answers 42601. Base and
tip answer alike:

| statement | 17.11 | tip |
|---|---|---|
| `DELETE FROM t WHERE EXISTS (SELECT 1 FROM t global WHERE t.a = 1)` | `t.a` is the outer row: deletes 1 of 2 rows | the tree of the statement without the alias, which on 17.11 deletes 2 of 2 |
| the same WHERE in `UPDATE t SET b = 'z'` | updates 1 of 2 | the tree without the alias, 2 of 2 |
| `DELETE FROM t USING u GLOBAL WHERE u.a = t.a` | 42P01 | binds |
| `DELETE FROM t x GLOBAL WHERE a = 1`, `UPDATE t x GLOBAL SET a = 1` | 42601 | binds |
| `SELECT t.a FROM t GLOBAL` | 42P01 | binds |
| `SELECT global.a FROM t GLOBAL` | runs | 42P01 |

The bound trees with and without the alias are equal (the hash of their Debug
text). Tried in a scratch extract: an unquoted GLOBAL made a plain folded name in
`keep_words`, as LOCAL is, with no condition on its neighbours. The crate's 32
tests pass, and 16 GLOBAL statements, `t GLOBAL JOIN u ON true` among them, then
answer as 17.11 does (outcome, SQLSTATE and types). Add rows, the DELETE with the
subquery first, which must check the level of `t.a` and not only that it binds.

**RW-2. A qualifier between INTERVAL and its constant is dropped (D-2, D-3).** The
pin's `parse_prefix_inner` (parser/mod.rs:1867) parses `INTERVAL [fields] [(p)]`
as a type, then calls `parse_interval` and leaves the type out. The card's fix
reads only a precision after the constant.
- `INTERVAL (0) '0.4 seconds'` is `00:00:00` on 17.11; here it is the tree of
  `INTERVAL '0.4 seconds'`. `DELETE FROM t WHERE INTERVAL (0) '0.4 seconds' >
  INTERVAL '0'` deletes 0 rows there; the tree bound here deletes 2 of 2.
- `INTERVAL DAY '1'`, `INTERVAL YEAR TO MONTH '1'`, `INTERVAL SECOND (2) '1.234'`,
  `INTERVAL DAY (2) '1'`, and HOUR, MINUTE and the rest: 42601 there, bound here.

Keep the precision, or refuse it with 0A000; the fields are 42601. A cast to
`interval(0)` and a column or alias named interval must stay as they are.

## The five points

1. **Dropped parts.** surface.rs read whole against the pin: every `..` stands in
   a refusing arm or in `check`'s list, and every `field: _` has a true reason. A
   field added to `Join`, `Offset` and `Interval` in a scratch copy of the pin
   stops the build at surface.rs:282, 564 and 1012. For the parser: 1,084,776
   statements (each keyword of the pin and each punctuation inserted at every
   place of 32 statements, and each token deleted). An insert that leaves the
   bound tree as it was is harmless spelling, a known case of F1, or RW-1 or RW-2.
2. **The token pass.** 188 statements of my own against 17.11: quoted words,
   strings, comments, dollar quotes, types, qualified names, functions, several
   statements in a string. No statement that was right at the base changed, `END`
   as a bare label apart. The new ISNULL word list is right: `by`, `set`, `values`,
   `between` and `update` as column names before ISNULL are tests on 17.11.
   Operator depth and staged forms read the tokens as written.
3. **Must be zero: 0.** Seed 20261221: 400,000 statements of one to three changes
   to 22 base statements, and the 1,084,776 above. Of the changed ones, all 931
   distinct statements without `;` that bind at the base or the tip were put to
   17.11: 18 run there and are refused here, each `END` as a bare label. The
   implementer's sets, asked again (1,227,673 statements, 1,233 changed that the
   base bound): 25 `END`, and 209 of the second group; each of the 209 holds a
   form the slice refuses. No panic anywhere at the tip.
   Hostile input, 195 statements in a debug build: nesting is 54001 from 47
   parentheses (24 nested subqueries) up to 100,000; chains of 10,000 operators
   under 0 to 40 parentheses
   bind and 10,001 are 54001; lists of 10,000 to 80,000 are linear. A chain of set
   operations is quadratic, at the base too (F8).
4. **D-6.** 34,000 operator and function calls, 29 types, `$n`, NULL and a string
   at each position. The 16 panics of the base and its 6 wrong 42725 (time +
   unknown) now answer as 17.11, parameter types included. The 168 answers 42725
   that both sides give stay, and no other answer changed.
5. **Parameter types and record.** Over all of these sets, no parameter type and
   no relation entry differs where base and tip both bind. The function list
   differs only for a corrected ISNULL. The probe's record check found nothing.

## Gate runs

`fresh-gate.sh` (from the scaffold): commit 825ca11b, base
4814dad612ee6bdefe3465aa992a29f3b1a37ad7, GATE EXIT=0. Acceptance lines 1 to 11:
ok. Line 12 (`gate.sh`) gave GATE EXIT=1 twice in the target directory the fresh
gate had used: `r13a_no_script_op_probe_on_stderr` (e4-recovery) ran a binary with
the deleted checkout's path compiled in. In a new target directory it is GATE
EXIT=0. It is no fault of the card. Scope: seven files, all allowed.

Mutants: each on a fresh extract with bind_surface, bind_resolve and bind_names;
the unchanged source passed before and after (13 of 13). All 33 are killed, by the
named test each time; number 30 by the row `ORDER BY isnull(a)` the implementer
added. Of my 14, 11 are killed. G9 shows no difference I could name. G11 and G15
are F7.

## Follow-ups (all predate the card)

- **C-2o-F5 (P, before C-5). Two operators bind in the wrong order, silently.**
  `NOT EXISTS (q) IS NULL` is read as `(NOT EXISTS (q)) IS NULL`; 17.11 reads
  `NOT (EXISTS (q) IS NULL)`, so a DELETE with it removes 2 of 2 rows there and
  the tree bound here removes none. `-a ^ 2` is read as `-(a ^ 2)`; 17.11 reads
  `(-a) ^ 2`, 4 and not -4 for 2. The pin's precedence; no part is lost.
- **C-2o-F6 (P, before C-5). A qualified name that is ambiguous binds.** `SELECT
  q.a FROM (SELECT 1 AS a, 'x' AS a) q` and `DELETE FROM t USING (SELECT 1 AS a, 2
  AS a) q WHERE q.a = t.a` are 42702 on 17.11; the first column is taken here.
- **C-2o-F7 (S, tests only).** Step e has no row for "none left strips none" (G11)
  nor for a conflict at one of two unknown positions (G15). Both need two unknown
  arguments; I did not find a statement of the test catalog that shows them.
- **C-2o-F8 (P, not before C-5 by itself).** Binding a chain of set operations is
  quadratic: 1,250, 2,500, 5,000 and 9,990 UNIONs take 0.2, 0.9, 3.3 and 13 s in a
  debug build; the base is no faster.

For F1's list: string constants as names (`DELETE FROM 't'`, `UPDATE t SET 'a' =
1`) and `'x'::text()` bind here and are 42601 on 17.11.

NIT: the module header of surface.rs says every match has no `_` arm; `OnInsert`'s
has one, and it refuses. Correct the sentence with the rework.

Evidence: ~/.cache/nv3-review/gate-C-2o/.
