Card: C-2v
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: C-2v gate 1 (Claude Code session 749d297f-2c6e-4cee-9a7d-99aa5890eccf, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code)
Date: 2026-12-24
Gate-exit: GATE EXIT=0
Commit: 3db795ff4ae051b70c9077984e105d4cbefef403
Mutants: G-OUTPUT-UNNUMBERED -> t_grouping_rows, G-CONST-TYPED -> UNCAUGHT, G-ANY-LEVEL-READ -> t_equal_spellings+t_grouping_rows, G-OPERAND-OWN-DIGEST -> t_equal_spellings+t_operand_once, G-LENGTH-BY-ARGUMENT -> UNCAUGHT, G-FIRST-USE-NOT-MET -> UNCAUGHT, G-SORTED-BY-PLACE -> t_grouping_rows, G-FIRST-OPERAND-UNCHECKED -> t_grouping_rows, G-RIGHT-READS-LEFT -> UNCAUGHT, G-READ-KEPT -> UNCAUGHT, G-EXPANSION-NOT-NOTED -> UNCAUGHT, G-EARLIER-STEPS-UNCOERCED -> UNCAUGHT, G-KEYS-FIRST-ITEM-ONLY -> UNCAUGHT, G-FINAL-CHECK-ONLY-HAVING-AGG -> t_bind_names+t_equal_spellings+t_grouping_places+t_grouping_rows+t_operand_once, G-CHAIN-TYPE-OID -> UNCAUGHT, KEY-ITEM-WALKED -> UNCAUGHT (equivalent, as said), OWN-OPERAND-INSIDE-FORGOTTEN -> UNCAUGHT (equivalent, as said), KEY-MATCHED-INSIDE -> t_grouping_places+t_grouping_rows, COLUMN-UNREAD-INSIDE -> t_grouping_places+t_grouping_rows, MERGED-ONCE-FOR-BOTH -> t_grouping_rows, MERGED-NOT-REMEMBERED -> t_grouping_visits, CHECK-BEFORE-LOCK -> t_grouping_rows, OPERAND-NOT-MET -> t_equal_spellings+t_operand_once, DIGEST-UNUSED -> t_grouping_visits, DIGEST-HOLDS-TYPMOD -> t_equal_spellings, REFERENCE-NOT-READ-IN-KEYS -> t_grouping_places+t_grouping_rows, HELD-DROPPED -> t_equal_spellings+t_operand_once, RIGHT-OPERAND-LATE -> t_grouping_rows, CHAIN-NOT-FOLLOWED -> t_bind_names+t_grouping_rows, SUBQUERIES-FIRST -> t_grouping_rows, OWN-READ-INSIDE-FORGOTTEN -> t_grouping_rows, OWN-REPEATS-AFTER-READING -> t_grouping_rows
Followups: C-2v-F4, C-2v-F5

No statement of my sets binds here that 17.11 refuses for grouping, and none panics. Departure 1 is
right and whole as far as my sets and my reading go. What is left is one refusal of a rare spelling,
which the base has too, and rows that five mutants show to be missing. Neither must come before C-5.
Evidence: `~/.cache/nv3-review/gate-C-2v/`.

**Fresh gate.** The scaffold's own `fresh-gate.sh`, from scaffold 9c7dcbe12fa0514c57955a5e553552f348ec2ddf:
`fresh-gate: base 9c7dcbe12fa0514c57955a5e553552f348ec2ddf`; test, clippy, fmt, deny, wasm32, relbuild,
the two selftests and api-surface EXIT=0; enforcement-tests SKIPPED (no scripts or tools changed).
Last line `GATE EXIT=0`.

## 1. Against 17.11

"Wrong" is bound here and refused there. Base numbers are from the implementer's base binary.

| Set (mine) | Asked | Wrong, base -> tip | Refused here only, tip |
|---|---|---|---|
| dg, every ordered pair of 84 near-equal spellings, 5 contexts | 35,280 | not compared -> 0 | 162, types and operators unsupported here |
| nm, the grid of departure 1 | 60,000 | 1,641 -> 0 | 0 |
| n2, departure 1 over VALUES, IN and ANY, FROM subqueries, set operations, DISTINCT, 3 levels | 17,506 | 4,619 -> 0 | 0 |
| kb, nested queries, merged columns, outer references, numbers, aliases, HAVING | 100,000 | not compared -> 0 | 551, F4 |
| kc, the same, another seed and more shapes | 110,000 | 3,926 -> 0 | 936, F4 |
| gc, aggregates at other levels | 110,000 | 4,516 -> 0 | 11, F4 |
| mc, DML and set operations | 60,000 | 1,374 -> 0 | 3, F4 |
| ch, chains of FULL, LEFT, RIGHT and INNER joins with typmods | 20,000 | not asked -> 0 | 0 |
| ka, ga, ma, first tries, many of them unsupported here | 160,000 | not compared -> 0 | unsupported |
| pa, set operations, parameters, several faults | 80,000 | 64 at the tip, none for grouping | - |

pa's 64 are the test catalog's array-literal parser. The card's e1 (128,496), s1 (66,550) and tg (19,504)
are all the same as 17.11 on my binary. Statements that base and tip both bind print the same types and
names in hand, dg, pa, nm, kc, gc and mc.

**Departure 1** (a subquery's keys are numbered before merged columns are read) is what 17.11 does:
its parser numbers them when it transforms the subquery, and `flatten_join_alias_vars` comes later.
nm and n2 hold it in every place of a subquery I could write: 0 of 77,506 differ.

## 2. Digest, counting, stack, cost

Two different expressions cannot be taken for one: a digest only picks the keys to compare, and
`Pairs` decides. A digest that told two equal nodes apart would refuse, never bind.

Stack: release tip as the base in every shape, at most 327 KiB; debug at most 1,295 KiB (base 1,327).
MIN_STACK is 3 MiB and 16 MiB. The largest rise is 8 KiB.

CPU seconds, least of 3, interleaved, on a loaded shared host:

| Statement | Base | Tip |
|---|---|---|
| UNION ALL, 400 legs of 20 | 0.334 | 0.435 |
| UNION ALL, 800 legs of 20 | 1.164 | 1.667 |
| UNION of literals, 400 of 20 | 0.355 | 0.475 |
| 400 nested UNION legs | 0.421 | 0.536 |
| keys by number that read merged columns, 400 by 50 (348 KB) | 6.824 | 8.696 |
| the same, 200 by 50 | 2.292 | 2.566 |
| subquery keys, 400 by 100 deep | 8.238 | 6.070 |
| subquery keys, 800 by 10 | 3.114 | 1.667 |
| 800 keys in operators | 1.642 | 0.580 |

The accepted cost is confirmed, and it grows with the legs: +43 % at 800. One more thing is slower,
keys by number that read merged columns, by a quarter; it is quadratic before and after. The worst I
wrote took 10.5 s (800 by 20 of that shape, once, base UNMEASURED). Nested queries with numbered keys to
depth 7 (210 KB) grow with the text, at most 1.4 s, base and tip alike.

## 3. Changed rows and the 37

Justified, each asked of 17.11 again. 36 statements hold two faults, and the one that now comes first is
the scalar `(VALUES ...)` read as a function (42883, older) in LIMIT or OFFSET; one is C-2l-F5's XX000.
Both sides refuse all 37. The changed rows are those the card's Work 3 lists and carry 17.11's words.

## 4. Mutants

14 of the card's 28, 3 of the implementer's own 14, and 15 of mine. Of the first 17, 15 are caught, and
KEY-ITEM-WALKED and OWN-OPERAND-INSIDE-FORGOTTEN pass: I agree that they are equivalent (an item that is a key equals it at
its root; inside a subquery no key is looked for).
Of mine, 6 are caught. The other 9 pass the whole nucleus-sql suite, and I asked statements of most:

| Mutant | What it does to answers |
|---|---|
| G-RIGHT-READS-LEFT: a merged column that reads its right copy follows the left | ch: 370 of 20,000 differ, 13 bind wrongly |
| G-CHAIN-TYPE-OID: a chain of merged columns ignores the typmod | ch: 6 refused that 17.11 binds |
| G-CONST-TYPED, G-LENGTH-BY-ARGUMENT: a length coercion's call has another digest than the cast | each 140 of dg and 22 of f4, refused only |
| G-EARLIER-STEPS-UNCOERCED: legs before the last keep their type | by reading, a leg of the wrong type in the tree; UNMEASURED |
| G-EXPANSION-NOT-NOTED | none: ch, dg, f4, n2 and nm the same |
| G-READ-KEPT, G-FIRST-USE-NOT-MET, G-KEYS-FIRST-ITEM-ONLY | none by reading; the last two cost only |

The first five are missing rows: C-2v-F5.

## 5 and 6. Scope, comments, Acceptance

8 files, all in Touch only; trailers on all 4 commits. Acceptance lines 9, 10 and 11 run by me: ok.
Line 12 is the fresh gate. Lines 1 to 8 were not run as written; the fresh gate runs its own form of them.

NIT: group.rs's module doc says a merged column of the level is met "once however often it is read"; it
can be twice, outside a subquery and inside one, as the key of `merged` has it.

## Follow-ups

**C-2v-F4** (a refusal only; the base has it; not before C-5). A written call of a length coercion's
function equals the cast at its own node, but not where the typmod shows one node up: a subquery's
output, `ARRAY[...]`, a UNION leg, and NULLIF for numeric. 17.11 binds
`SELECT ARRAY[a::numeric(6,2)] FROM t GROUP BY ARRAY["numeric"(a::numeric, 393222)]`; here it is 42803
(42P10 under DISTINCT). 22 of the 56 statements of my set f4.

**C-2v-F5** (rows only, the code is right; not before C-5). Rows, 17.11 asked first, that catch the five
mutants of section 4: a length coercion's call as a key beside the cast; a merged column that reads
the right side of a RIGHT or INNER join, itself merged, over two joins; the same with typmods that
differ; and a set operation of three legs whose third changes the common type, with the first two
legs' conversions in the tree.

## Not run

The implementer's 2,467,921 saved statements, and r1 to r3, e3, p1 and xp* on my binaries; Acceptance
lines 1 to 8 as written; a base release build of my own; the other 14 of the card's
28 mutants and 11 of the implementer's 14.
