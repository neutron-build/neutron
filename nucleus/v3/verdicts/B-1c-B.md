Card: B-1c-B
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 Code review sub-agent nv3-S-PSI-gate-1 (Opus 5.6, claude-code session f10c7aa4-9e81-4716-9044-7f79b4cea7cf) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code; the follow-ups B-1b-A-F1 to F3, B-1c-F-F1 and F2 carried out here are of its own verdicts
Date: 2026-12-28
Gate-exit: GATE EXIT=0
Commit: d88665e66a89aefe4d674bff00f758c3d0193109
Mutants: 11 in code on the suite's own tests: 9 caught (8 of the author's list, 1 of the gate's), TAG-KEY-CHANGED-LOST and TAG-MOVED-LOST not (F2); the author's others are taken from their logs, not run again
Followups: B-1c-B-F1, B-1c-B-F2, B-1c-B-F3

## Verdict in brief

I found no way to lose an acked commit, to tell "aborted" of one whose append was called, or to show an `On` commit before it is durable. The order and the one rule are as the card has them. One danger lies at the edge to the next card: a write that the apply must refuse stops the store and, once its record is durable, the store does not open again (F1, seen). No client can reach it today, since only the crate can write into a `Txn`. B-1c-C opens that door, so it must be shut there first.

## Gate run

fresh-gate.sh run on a test machine by vm-gate, base given by hash. `fresh-gate: commit d88665e66a89aefe4d674bff00f758c3d0193109`, `fresh-gate: base 0a2c7aff55f77d4f5499deff12b9868fa39671ff`, `fresh-gate: checks passed (5584 files hashed in 1.71 s)`, `fresh-gate: 2 file(s) matched through their eol conversion`, `run-tests: 188 of 188 ok in 469 s`. Steps test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest, api-surface: `EXIT=0`; `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)`. Last lines: `GATE EXIT=0`, `vm-rc=0`, then the machine's end line. One run.

An earlier run on 4c89be36 was red for `cargo fmt` alone (`runlogs/vm-gate-B-1c-B.fmt-red.out`). d88665e6 is directly on it and breaks one assertion of `commit/tests.rs` over five lines as rustfmt does; I read the diff, and nothing else is in it. My own runs were made on 4c89be36 and hold for the new tip.

## The gate's own runs

One sandbox job. Each crash test ran alone and by exact name. "Suite" is the test that is not ignored.

| Build | Test | Result |
|---|---|---|
| the commit | the suite's `t_power_cut_at_every_call`; `t_power_cut_after_a_failed_call` | pass: 2,706 and 2,742 states, 26 s; 1,881 states, 8 s |
| ACK-NO-SYNC | suite, every call; the harness's 12 logs | caught; caught |
| DONE-BEFORE-SYNC | the same two | caught; not by the 12 logs |
| APPLIED-OWN-TS, DONE-BEFORE-APPLY, OFF-NOT-WRITTEN, APPLY-SKIPS-LAST | suite, every call | caught, each |
| APPLY-ERROR-ABORTS, SYNC-ERROR-ABORTS | suite, a failed call | caught, both |
| SYNC-TRUSTS-LOWER, mine: no own sync while a lower commit is open | suite, every call; the 12 logs | caught; caught |
| TAG-KEY-CHANGED-LOST, TAG-MOVED-LOST, mine: the apply writes the plain tag | the whole suite of the crate | **not caught**: 109 passed, twice (F2) |
| the judge with every set of the loose operations at 1 to 7 loose | the two ignored wholes | pass: 11,340, 11,706 and 5,866 states, of which 5,824 and 5,894 sets in the first two; 105 s and 20 s (F3) |
| the commit, a key-changed put and a moved delete | mine | the tags in the trees are right |
| the commit, a write into tree 77, which is not there; a neighbour's sync between its append and its apply | mine | told unknown, XX001, stopped; **the next open fails**: "writes into tree 77, which neither the image nor a record before it holds" (F1) |

## 1. The one rule

- `phase` is read in one place. `Sent` stands on the line before `append_commit`. Before it: the mark, the cancel, 54000, 53200, `admit`, `section`; none has appended anything. After it every `?` is unknown.
- `Drop`: `Open` ends the session, then purges. `Sent` stops the store before the session, the locks or the memory go. `Over` does nothing.
- A panic before the append is an abort; at `Sectioned` the sequencer's own guard marks too. From the append on the phase marks. A second panic, inside `Drop` while one unwinds, ends the process: a crash, which the rule covers.
- `Off` that fails at its last write is unknown, after its locks are free. The store has stopped, and any later `On` commit syncs a prefix that has it.

## 2. The order

As the card has it, in both modes. `materialized()` is read after `done`. A checkpoint beside a lower, unapplied commit is reached and judged. An `Off` commit is visible before it is written; C-T0 §3.5 allows it, and the judge's "seen" rule is rightly for `On` only.

## 3. Refusals before `admit`

The length, the memory, the order of the ops, the number and the ts are safe: the write set gives puts and deletes alone, and its `record_len` is exact. Two things are not checked before the append: that the tree is there, and that the caller's `Limits::page_size` is the store's. F1.

## 4. The judge

- It is independent: a plain map, the test's own rows, and the ts from the log. It calls nothing of `commit.rs`; it reads with the store's own open and `seek_ge`.
- It checks what the card asks: exact contents, each acked commit, no aborted one, each `On` commit that was seen, `Off` with all writes kept, and in one state of 20 a further commit and a second open.
- **"sets 0" is right as a count, and a kind of state is never made.** Above 7 loose `subsets()` gives random states, below it only `choices()` ran. So with 4 to 7 loose, two lost beside two kept never came. That was my own wording in B-1c-F-F1. I ran those states: all green. F3 keeps them.
- The judge does not cut the power a second time during the recovery; that is the open's own tests' work.

## 5. The split

The part catches all eight of the author's mutants that I ran on it, and it reaches the four states the card names. The author ran their mutants on the part as well.

## 6. The lock table's follow-ups

F1, F2 and F3 of B-1b-A are closed, each with a test that fails without the fix, by the author's log. The counters, the purge's hook and the commit's hook are `cfg(test)`. Of the product only `Waits::stop_with` is new in `wait/mod.rs`, as the card asks.

## 7. The two gaps the report names

- **VISIBLE-BEFORE-STATE**: no reader can tell yet, as verdict B-1c-A says. It needs a line in the SSI card (B-2c), not a follow-up here.
- **PCT shares**: none needed. Each such mutant fails by execution 6, and the crash evidence does not rest on PCT.

## The store's suite, red once

The author's first run failed after 589 s and the test's name is lost. Seven later runs on the same code passed: two of the author's and the orchestrator's five (574, 319, 330, 278 and 279 s; `runlogs/vm-B-1c-B-flake.out`). So it was not seen again, and it is not explained: a rare fault of the store's tests, or of the store, is still possible.

By the diff this card can hardly be the cause. In the store it adds one field, `Snapshot::above`, a length read in a hold of the section that was there before; no store code reads it. In `disk.rs` it changes comments and adds one unit test. Which test failed is unknown.

## The report's PASS lines

The report says fmt PASS and cites `final.out`. That log has no fmt and no clippy in it, and the author's last run of fmt, `jobC.out` at 23:08, is red with exactly this assertion. So that line was wrong on the author's own evidence. I held the others against the logs: the crate's 109 tests, clippy, doc and wasm32 are in `jobC.out`, the 17 names, the lint of the surface and the store's exit 101 in `final.out`, as told. The mutants I looked up (step 1's three, OPS-KEPT, OFF-NOT-WRITTEN, OWN-SECOND-WAL, ABORT-KEEPS-LOCKS) are there too. The official check stands for the PASS lines; nothing here rests on the report's word for them.

## For B-1c-E and B-1c-C

- B-1c-E: nothing changes.
- B-1c-C: F1. `How.limits` must not carry the page size and the longest record as the caller's word. And `DeleteEntry` in its table of `checked` never reads the store, so a tree that is not there passes there; the other writes meet it in `newest`.

## Follow-ups

**B-1c-B-F1 (FIX-NOW, in B-1c-C, before its operations are public).** What the apply must refuse has to be refused before `admit`. (a) `begin` takes `page_size` from the store's identity, or refuses another one with `TxnError::Limits`; the longest record likewise. With a larger page size a key past `K_MAX` passes the write set, and `insert` refuses it at the apply and, by reading, again at each replay. (b) Before `admit`, each tree of the write set is looked up; one that is not there is `Aborted`. A look in the write operation alone leaves `DeleteEntry` out. Tests: both cases with the record made durable before the apply, as in my run; each is told aborted, the store goes on, and it opens again.

**B-1c-B-F2 (PRE-RELEASE, tests).** No test commits a key-changed put or a moved delete, and `entries` gives a chain the tag 0 whatever it has. If the apply wrote another tag than the replay, a checkpoint with half a commit in it would make the next open fail (I-ENTRY-UNIQUE). Give the crash rows both flags, one of them on the 700-byte value, and let `entries` keep a chain's tag. Both TAG mutants must fail.

**B-1c-B-F3 (PRE-RELEASE, one line in the judge).** In the ignored wholes take `subsets()` at every cut with something loose, not only above 7. Measured: 105 s for both modes and 20 s for the failing calls.

NIT: `commit.rs`, "What is held at each step": from "the append" down the cells stand one column off ("the phase stops the store" is under errors), and the first table's rows are broken over two lines, so neither renders.
NIT: `row_locks.rs`, module docs: "counts the list's holders under that mutex with none of its own beside" is hard to follow; say that a purge drops its clone before it lets the shard go.

## Not run

The author's other mutants; the harness's whole; the wrong page size of F1 (a), which my test missed with a key too long for both sizes; a second power cut during the recovery; PCT shares; another architecture than x86-64.
