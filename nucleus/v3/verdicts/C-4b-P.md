Card: C-4b-P
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: nv3-C-4-0q1-gate-1 (Claude Code session ab428353-890d-476e-9c8e-ca4607f732a4, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code)
Date: 2026-12-25
Gate-exit: GATE EXIT=0
Commit: 3db94c9c58b309c34290be4ca14d6fc5c9a6dcca
Mutants: KERNEL-ERROR-REFUSED -> operators_that_are_right_pass, ANY-XX000-WILL-DO -> each_thing_that_is_forgotten_is_noticed, A-PULLED-BATCH-UNSEEN -> each_thing_that_is_forgotten_is_noticed, A-FILTERS-BATCH-UNSEEN -> each_thing_that_is_forgotten_is_noticed, G-NEXT-RUN-IS-THE-SAME -> each_thing_that_is_forgotten_is_noticed, G-GONE-PLAN-MAY-OWE -> each_thing_that_is_forgotten_is_noticed, G-REFUSED-ROWS-UNSEEN -> each_thing_that_is_forgotten_is_noticed, ONCE-ASKS-FOR-ROWS -> a_filter_without_a_column_is_asked_once, ONCE-HIDES-ITS-ERROR -> a_filter_without_a_column_is_asked_once, FILTER-LOSES-THE-ERROR -> a_filter_gives_the_rows_before_an_error, PROJECT-KEEPS-ALL -> a_projection_gives_other_columns, PROJECT-LOSES-THE-ERROR -> a_projection_gives_other_columns, LIMIT-GOES-ON-COUNTING -> a_limit_reads_its_numbers_at_the_start_of_a_run, LIMIT-0-READS -> a_limit_of_0_reads_nothing, NULL-IS-0 -> a_limit_reads_its_numbers_at_the_start_of_a_run, LIMIT-WITHOUT-OFFSET -> a_limit_reads_its_numbers_at_the_start_of_a_run, LIMIT-READS-ON -> a_limit_reads_its_numbers_at_the_start_of_a_run, VALUES-ERROR-FIRST -> values_come_in_batches_and_an_error_after_them, VALUES-NOT-HALVED -> values_come_in_smaller_batches_when_memory_is_short, VALUES-STAY-FAILED -> values_come_in_batches_and_an_error_after_them, VALUES-GO-ON -> one_row_without_a_column, G-ANY-ERROR-WILL-DO (gate) -> each_thing_that_is_forgotten_is_noticed, G-DISGUISED-LENDS-NOT (gate) -> each_thing_that_is_forgotten_is_noticed, G-LIMIT-SECOND-BATCH (gate) -> a_limit_reads_its_numbers_at_the_start_of_a_run, G-LIMIT-BEFORE-OFFSET (gate) -> a_limit_reads_its_numbers_at_the_start_of_a_run, G-VALUES-ERROR-NOT-FINAL (gate) -> UNCAUGHT
Followups: C-4b-P-F1

The operators do what the card says. One sentence of the trait's docs is not what 17.11 does. Evidence: `~/.cache/nv3-review/gate-C-4-0q1/`. Builds, tests and mutants ran on test machines, each counted run ending with `vm-rc=0`. Lighter process (tier F): the card's mutants and a few of mine, no sweep.

## 1. The first commit (C-4-0r; b85a9c5a, the same patch as 8efb1677 by `git range-diff`)
- **F1 of C-4-0o is closed.** The rule "a pulled batch is dropped before the next is asked for" is right for the operators I can think of: what a merge join, a window or a set operation needs of an earlier batch it has to copy to its own store anyway, and two inputs have one hand each. `Pipeline` keeps the rule itself (read): it asks its source only with an empty work list and holds no batch that it has returned. NIT: only the testkit enforces it, over a source in `Disguised` or an operator in `Checked`; a puller over a bare scan that holds its batch passes (`gate_new.rs`, "filter Checked false, drops the old batch first false").
- **F2 is closed but for HAVING and volatile calls**: C-4b-P-F1.
- **F3 is closed by naming.** The three things that `Proof` does not see are in its head, with the tests an operator's card owes.
- **`Proof` lets no new mistake pass but the one in the card's Limits.** The former gate's operators run again: the projection with a kernel that makes a vector passes; the puller passes when it drops its batch first, and fails when it does not and the filter is in `Checked`; the broken hash joins and sorts fail as before. The older nested loop of `gate_proof.rs` fails, before this card as well: it keeps its batch after an error, and `gate_new.rs` has it right, which passes. Broken ones of my own (`gate_k.rs`, `mistakes_in_words`): a puller that tells 53200, or 57014, in the kernel's XX000 words fails, and so does one that tells XX001 as another XX000; one that tells XX001 in exactly those words passes, as the card says.

## 2. The operators
- Filter, Project, Limit and Values read line by line. OFFSET comes before LIMIT, NULL is no bound, sums past the end of a u64 stay at it, LIMIT 0 asks for nothing, a value's error comes after the rows before it.
- Against 17.11 through C-3-0's plans: 48,000 answers of statements of my own, with bounds inside and outside parentheses, NULL, negative and volatile ones, and VALUES of one to four columns: no row differs where neither side has an error (C-3-0's verdict, part 3, has the differences in errors and calls, which are the plan's).
- 17.11's `int8(int4)` is OID 481, strict and immutable, as here.
- NIT: G-VALUES-ERROR-NOT-FINAL is not caught. An error in the first row of a batch is made again when the source is asked again; the pipeline above does not ask again.

## 3. Gate
- Scope: the fourteen paths of Touch only. The diff is the one that the card's sha256 names.
- On C-3-0's tip, which holds this commit: the whole suites of the three crates, clippy, fmt, wasm32 and the API-surface lint rc 0.
- fresh-gate.sh run on a test machine by vm-gate, `--base 32b031c228e7ea083bf52631e9b7e78925efa54a 581b8f182fef7ee5d03472c7d387770ab0eb3ee1` (`fg-group.out`): test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest and api-surface EXIT=0, enforcement-tests SKIPPED (no scripts/ or tools/ change), `GATE EXIT=0`, `vm-rc=0`; 1644 tests passed, 0 failed, 1 ignored. **One run for the group** (lighter process): it is of C-3-0's tip, from the base before C-4b-P, and stands for both cards. No run was made of 3db94c9c alone.
- UNMEASURED: the card's Acceptance lines one by one; the same commands ran on C-3-0's tip.

## Follow-up
**C-4b-P-F1** (FIX-NOW: C-4c-1's and C-4e-1's authors build on it; class: other, an error that would be missing). `Operator::start` says that a sub-select in HAVING waits for a row, always. Asked of 17.11 (`pg/set/h.sql`, `pg/out/h.out`): over an empty table `SELECT a FROM none GROUP BY a HAVING (SELECT bad('h1')) = 1` and `SELECT 1 FROM none HAVING (SELECT bad('h2')) = 1` raise, for a HAVING without a column and an aggregate is a One-Time Filter; so does the ON of an inner join without a column (`j1`). The same place calls "a filter that reads no column" a thing of the start; with a volatile call it is not (`WHERE bad('w1') = 1` over an empty table raises nothing), as `Filter::once` and the plan have it right. NIT in the same words: an index scan evaluates a sub-select in its key without a row (`i1`), which hangs on the plan.
