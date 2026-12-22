Card: C-2q
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: nv3-C-2q-gate-1 (Claude Code session 8cba55d1-6a2a-426b-b614-69ca0df3fa79, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code)
Date: 2026-12-22
Gate-exit: GATE EXIT=0
Commit: 7f290ff6c402808e64f49e2a832ef83f4a6c04c6
Mutants: 1 MATCH-AT-COMPARISON -> t_operator_pairs, 2 SPACESHIP -> t_operator_pairs, 3 OPERATOR-WORD -> t_operator_pairs, 4 QUANTIFIED-AT-OP -> t_operator_grouping, 5 SIGN-LOW -> t_operator_pairs, 6 SIGN-ABOVE-CAST -> t_operator_pairs, 7 PREFIX-LOW -> t_operator_pairs, 8 NOT-EXISTS-PIN -> t_operator_pairs, 9 NOT-EXISTS-DEPTH -> t_bind_limits, 10 QUERY-ONCE -> t_operator_pairs, 11 QUERY-CLOSE-FIRST -> t_operator_grouping, 12 ANY-IS-A-NAME -> t_operator_grouping, 13 IS-ASSOCIATES -> t_operator_pairs, 14 COMPARISON-ASSOCIATES -> t_operator_pairs, 15 PATTERN-ASSOCIATES -> t_operator_pairs, 16 POSTFIX-CHAINS -> t_operator_pairs, 17 THROUGH-PARENTHESES -> t_operator_grouping, 18 QUANTIFIED-UNCHECKED -> t_operator_pairs, 19 LOW-BOUND-LEVEL -> t_operator_grouping, 20 LOW-BOUND-WORDS -> t_operator_grouping, 21 LOW-BOUND-ROOT -> t_operator_grouping, 22 LOW-BOUND-PARENTHESES -> t_operator_grouping, 23 SIGN-AT-ROOT -> t_operator_grouping, 24 SIGN-PARITY -> t_operator_grouping, 25 SIGN-PLUS -> t_operator_grouping, G3 SOME-IS-NO-QUANTIFIER -> t_operator_pairs, G7 PLUS-SIGN-LOW -> t_operator_grouping and t_operator_pairs, G8 QUANTIFIED-ANY-LEVEL-60 -> t_operator_pairs, G9 NOT-EXISTS-STOPS-AT-IS -> t_operator_grouping and t_operator_pairs, G10 QUANTIFIED-ENDS-IN-OPERAND -> t_operator_pairs, G11 BETWEEN-ENDS-WITHOUT -> t_operator_grouping and t_operator_pairs, G4 LOW-DISTINCT-RIGHT-UNREAD -> UNCAUGHT (F4), G5 LOW-ENTERS-CAST-CALL -> UNCAUGHT (F4), G6 SIGN-NOT-THROUGH-PARENS -> UNCAUGHT (F4), G12 LOW-CAST-UNREAD -> UNCAUGHT (F4), G13 LOW-SOME-NAMED-ANY -> UNCAUGHT (F4), G15 ANY-QUOTED-IS-A-WORD -> UNCAUGHT (F4), G1 WORD-OPERATOR-QUANTIFIES -> UNCAUGHT (no answer changes), G2 WITH-NOT-A-QUERY -> UNCAUGHT (no answer changes), G14 COMPARISON-IN-LOW -> UNCAUGHT (no answer changes)
Followups: C-2q-F1, C-2q-F2, C-2q-F3, C-2q-F4, C-2q-F5

## Summary

The class is closed as far as I could find: of 35,936 random expressions 17.11
runs, the tip groups all 35,936 as 17.11 does, and the base 18,634. No statement
that was right at the base is wrong now. I found no defect in the card's code. Six
of my mutants survive on answers the tip gets right (F4, tests only). The stack
class of F3 is older than the card and much nearer than its text says: 64 `IN (1)`
in debug and 456 in release, not 10,000.

## The numbered points

"17.11" is the pinned image. Trees were compared through its `pg_get_viewdef`,
with the bound tree printed fully parenthesized.

**1. The class: closed.** `t_operator_pairs`'s level table agrees with gram.y's
`%left`/`%right`/`%nonassoc` list as I know it; I did not open the PG source, the
sets below are the check. Own set, seed 731906: 60,000 expressions of 2 to 8
operands, about half in DELETE and UPDATE conditions, with CASE, CAST, typed
literals, comments, quantifiers over arrays and queries, and low bounds.

| 17.11 | count | tip | base |
|---|---|---|---|
| groups it | 35,936 | alike 35,936 | alike 18,634, otherwise 13,899, refused 3,403 |
| 42601 | 17,440 | 42601: 17,135; 0A000: 305 | - |

The 305 are 146 WITH and 159 dollar-quoted constants, which the slice refuses. None
binds. No panic.

**2. D-2's doubled parentheses: sound.** Hand list of 377 statements (points 2 to 4:
strings, comments, dollar quotes, nested quantifiers, set operations, WITH, doubled
parentheses, several statements, staged forms, quoted `"any"`): right at both 242,
repaired 69, differing from 17.11 at both 66, lost 0. 140,000 token-mutated and
nested statements, seed 88117: no panic, and 54001 on the same statements at base
and tip. Four garbage or refused statements changed only their error code (NITs).
`a = ANY (((SELECT ...)))` and `ANY ((SELECT ...) UNION ...)` run on 17.11 and are
refused at base and tip alike (F5).

**3. D-3 and D-4: sound.** In both sets nothing 17.11 runs is newly refused, and
nothing it answers 42601 binds through a grouping. (Reserved words as aliases bind
still: C-2o-F1.) Both walks name every variant of the pin's `Expr`, with no
catch-all.

**4. D-5: sound.** int2, int4 and int8 edges, `-5::int2`, `(-32768)::int2`,
`-(32768::int2)`, hex, octal and binary, `-0`, `1e10`, `- -1`, `-(1)`, `-$1`, LIMIT,
OFFSET, ORDER BY and GROUP BY `-1`, INTERVAL and typed literals: each as 17.11.

**5. Must be zero: 0.** Own typed set, seed 4409217: 60,000 statements in 9 forms.
Tip trees that differ from 17.11's: 0. In 23 statements the base's types agreed with
17.11 and the tip errs. 15 are statements 17.11 runs; all had a wrong tree at the
base and have the right one now, and stop at an operator the slice lacks (`boolean
|| text`, C-2o-F4). In 8, 17.11 errs too (42804) and only the code differs. 1,012
other differences from 17.11 are the same at the base.
*The implementer's 138:* 135 asked as views. In 134 the base's tree is wrong and
the tip's right. The last (a FULL JOIN's ON) looked right at the base only because
my printer leaves that condition bare; its tree was wrong as well. The 3 INSERT ...
ON CONFLICT cannot be views; by reading they are the same `~*`/`~~` before `||`.
**The claim holds.**

**6. The stack, for F3.** 2 MiB thread, one process each; the length that overflows:

| construct | debug | release |
|---|---|---|
| `[NOT] IN (list)` (`bind_in_list`), any clause, also mixed with `IS NULL` or `= true` | 64 | 456 |
| `IN (SELECT ...)` (`bind_leaf`) | 98 | 771 |
| `[NOT] BETWEEN` chained through a postfix (`BETWEEN false AND true IS NULL ...`) | 101 | 773 |
| `int4[][]...` in a cast (types.rs, over `Written::Array`), dimensions | 313 | 2,547 |
| `::int4::int4...` as an unnamed output column (`figure_colname`) | 1,855 | none at 10,000 |

The card made none worse: debug lengths are the base's and the release ones a
little higher. The bare BETWEEN chain is 42601 now. No overflow at 10,000 of:
`+`, `||`, `^`, IS tests, AND and OR, `= ANY`, `<> ALL`, low and high bounds, set
operations, joins of every kind, FROM items, CASE arms, coalesce arguments, IN
items, ARRAY, VALUES, ORDER BY, statements. Parsing alone, and dropping the parse
tree, hold at 10,000 for the five above too.

## Rulings on the card's text

- **F3's "a chain of 10,000 IN (1)"** is true and far too mild: see the table. An
  ordinary generated statement reaches 456. F3 stays SERIOUS and before C-5.
- **Limit 3, "every chain of 10,000 that binds today":** holds for what binds. The
  five constructs above did not bind at that length at the base either.

NIT: `NOT EXISTS (<garbage>) ARRAY[1] true` is 0A000 and was 42601, because
`parse_after_not` calls `parse_prefix`, which tries a typed literal first.
NIT: `x LIKE SOME (ARRAY[1])` is 42601 and was 42883, as 17.11 has it. The card
leaves the form refused.
NIT: `x :: ISNULL` is 42883 and was 42704.

## Mutants

Fresh extracts, never the worktree; the unchanged source passed before and after.
The card's 25: all caught, each by the test it names. Of my 15, 6 are caught. The 9
others also survive the whole crate suite: three change no answer today, six are F4.

## Gate runs

`fresh-gate.sh` from the scaffold: base d0a9e1b08393c00a52e87adc7eb8af35b84ab7de,
`checks passed (5210 files hashed in 1.57 s)`, rc 0, last line `GATE EXIT=0`.
`enforcement-tests` was skipped by the gate itself (no `scripts/` or `tools/`
change). Acceptance lines 1 to 11 in a clone of my own: rc 0 each, line 8 under
`ulimit -v 10485760` and `timeout 300`. Line 12 is the fresh gate. Scope: five
files, all in Touch only; no unsafe, no new panic path outside tests.

**Not run:** the saved sets of C-2n and C-2o and the implementer's own sets again
(I used mine); the wire protocol's Parse.

## Follow-ups

- **C-2q-F1 (P, predates, not before C-5).** Operator tokens the pin splits. Added:
  `+~`, `@+` and `@~`; some of these erred at the base by accident and bind now,
  where 17.11 is 42883.
- **C-2q-F2 (S, not before C-5).** Spec text, as queued.
- **C-2q-F3 (P, SERIOUS, predates, BEFORE C-5).** The class is the table of point 6,
  with its lengths. Its tests must bind or refuse each construct at 10,000 on 2 MiB.
  Also `count == (a) > 1`, as queued.
- **C-2q-F4 (S, tests only, this card's code, not before C-5).** Rows, with 17.11's
  answers, which the tip gives: G4 `true BETWEEN a IS DISTINCT FROM NOT true AND true`
  42601; G5 `true BETWEEN CAST(NOT true AS bool) AND true` boolean; G6
  `-(2147483648) + 1` integer; G12 `true BETWEEN 1 = ANY (ARRAY[1])::bool AND true`
  42601 near ANY; G13 the same with SOME, 42601 near SOME; G15 `"any"(1)` 42883
  `function any(integer) does not exist`.
- **C-2q-F5 (P, predates, not before C-5; it fails closed).** `a = ANY (((SELECT a
  FROM u)))` is 0A000 and `a = ANY ((SELECT a FROM u) UNION SELECT 1)` is 42601; 17.11
  runs both.
