Card: B-1a-A
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: nv3-B-1a-A-gate (Claude Code session 7d91e954-dc8f-4fee-af06-01f27146a53c, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code)
Date: 2026-12-26
Gate-exit: GATE EXIT=0
Commit: ffd69267f01f510195516e07ef6ab28ca1a5e881
Mutants: SIZE-CHECK-OFF -> a_key_that_no_page_holds_is_refused_at_the_write, OWN-WRITES-SEEN -> a_statement_never_sees_its_own_writes + 2, KEY-CHANGED-NOT-STICKY -> a_run_is_as_the_text_says + 1, LOG-MOST-OFF -> a_run_is_as_the_text_says, RECORD-UNCHARGED -> a_write_is_charged_before_it_is_made, RECORD-SHORT -> no_record_is_longer_than_the_wal_takes + 1, BYTES-UNBOUNDED -> no_record_is_longer_than_the_wal_takes + 2, WRITE-TOO-LONG-OFF -> no_record_is_longer_than_the_wal_takes, CHANGE-UNCHARGED -> a_write_is_charged_before_it_is_made + 1, REFUSED-KEEPS-CHARGE -> a_refused_charge_changes_nothing_at_any_level + 1, COPY-CHARGED -> a_run_is_as_the_text_says, OLD-DATA-KEPT-CHARGED -> a_run_is_as_the_text_says + 3, ROLLBACK-PAST-S -> a_run_is_as_the_text_says + 2, ROLLBACK-DROPS-OLDER-LOG -> a_run_is_as_the_text_says + 1, MERGE-KEEPS-COMMITTED -> a_merged_scan_is_the_map_of_both, BYTES-ABOVE-RECORD -> limits_that_no_store_has_are_refused, G-DELETE-OP-SHORT -> a_run_is_as_the_text_says, G-VALUE-LENGTH-BY-USER-KEY -> a_key_that_no_page_holds_is_refused_at_the_write, G-RECORD-KEEPS-OLD-OP -> a_run_is_as_the_text_says, G-ROLLBACK-COPY-NOT-LOGGED -> a_run_is_as_the_text_says, G-ROLLBACK-BY-SEQ -> a_run_is_as_the_text_says, G-ROLLBACK-LOG-NOT-MOVED -> a_run_is_as_the_text_says + 1, G-LOCK-IN-PLACE-LOST -> a_run_is_as_the_text_says, G-ALONE-WITHOUT-HEADER -> no_record_is_longer_than_the_wal_takes, G-CREDIT-STOPS-HERE -> a_refused_charge_changes_nothing_at_any_level + 1, G-LAYER-HALF -> UNCAUGHT, G-BUFFER-REFUSED-KEEPS -> UNCAUGHT, G-SET-UNCHARGED-HEADER -> UNCAUGHT
Followups: B-1a-A-F1, B-1a-A-F2, B-1a-A-F3

I found no fault in the code. F2 is a gap in the tests; F3 is what later cards must settle.

## Gate run
fresh-gate.sh run on a test machine by vm-gate, on the commit above against base f23dbafb2d2cbe4f2a39c89db9625d60a50892e0: every step EXIT=0 (enforcement-tests SKIPPED, no scripts/ or tools/ change), GATE EXIT=0, vm-rc=0. Apart from it I ran the card's outside-names and scope lines (both ok), its tests, and the wasm32 build of the two crates, which gate.sh does not list yet.

## The size check (P4)
- By reading: the counted length is the encoder's, field by field: 19 + key + value for a Put, 15 + key for a Delete, and the store's own RECORD_HEADER_LEN. All lengths are fixed-width.
- By running, with `wal::encode` as the judge: 891 single writes (keys of 0 to 1,300 bytes, values of 0 to 2^24 + 1, tree ids 0, 1 and the highest; put, delete, lock) are equal to the byte. With `record` one byte below a write's length it is WriteTooLong, at the length it is not.
- 400 random fills with `bytes` equal to `record`, for segments of 228 bytes to 8 MiB: the encoded record never passes the maximum (fullest 0.930 of it), and `wal::place` takes it.
- Keys: 546 keys at the edge of K_MAX, with 0 to K_MAX/2 zero bytes, at all five page sizes: accepted exactly when `entry::entry_key` gives at most K_MAX.

## The model
Mine is a map of stacks from C-T0 2.1 and v7.8 2.1. 12,000 runs, 268,623 changes (114,524 refused, 20,054 of them with 53200, some by a charge made to fail at a random place), 20,641 rollbacks, 41,093 merged scans with random bounds and seq0; keys of 0 to 4 bytes from {0, 1, 255}, so prefixes and the empty key are frequent; empty values. No difference. After each refusal the key's layers, the tree's rows and the counts were as before, and the set went on.
Halloween: 3,000 runs of a statement that scans in parts, deletes each row found and inserts one ahead of itself: 24,402 rows, each once.

## Memory
- A counting allocator compared live bytes with the charge at every allocation inside the set: never above it (M1), in the model's runs, in the heap runs and in a stack of 5,000 locks on one key. At the end of each run, by rollback or by drop, charge and live bytes were 0.
- With glibc's rounding and the record added, at most 0.998 of the charge (values of 20,000 bytes); 0.76 to 0.96 for smaller rows.
- The allocator refusing a stack's buffer: 53200, nothing changed, the next write works.
- `Capped`'s own code on shuttle's atomics: two threads exhaustively, three threads in 100,000 random schedules: no cap passed, nothing left. shuttle treats Relaxed as SeqCst, so weaker orderings were not tested; each account is one atomic, changed by read-modify-write only.
- NIT: a charge that the account above then refuses stands for a moment in the lower one, so a second thread's charge that would fit can be refused too (shuttle finds the schedule). R-1-memory 2.3 says "only if", so it is allowed. R-1-A's ledger should know it.

## Shape
- **nucleus-mem and R-1-A.** By reading: `charge` and `credit` at once, nesting, cap and high-water mark are what R-1-memory 2.3 and 2.4 ask, and the debt of 5.2 fits behind `charge` in the ledger's own root. Moves from S to R_file are the ledger's own. It need not change first.
- **nucleus-mem and the executor.** It cannot take the crate today: it uses `List::{of, extend, has_room, pop, retain, share}`, `room` and `filled`, which are missing here, and its test kit passes foreign errors through `Account::charge`. All additions, no break: B-1a-A-F1.
- **nucleus-txn.** Small, and a refused large transaction leaves the set whole, as B-1d needs. Nothing outside the core crates can use it, so a changed signature stays inside. The changes I foresee are in F3.
- **Errors.** 53200, 54000, 0A000 and 22023 are right for their cases. I found no panic that a client's input reaches. If the allocator itself fails, `Arc<[u8]>` and `BTreeMap` abort, as the card says. NIT: on wasm32 the sums could wrap for a value near 2 GiB, but only with `record` that large, which no such store has.
- Nothing here rests on words that S-2a-3 (6d15559b) changes.

## Cost
Release build, x86-64 test machine, key 12 bytes, value 100, best of 5, ns for each key:

| Keys | put | own read | second layer | scan | rollback of that layer |
|---|---|---|---|---|---|
| 10 | 125 | 17 | 94 | 6 | 51 |
| 1,000 | 261 | 67 | 202 | 3 | 110 |
| 100,000 | 599 | 354 | 616 | 15 | 445 |

## Mutants
16 of the author's 40 and 12 of mine; the names above are committed tests only. In the main mutant run my own model test was red without a mutant, because its allocator counters are shared by parallel tests. I count nothing from it there; the committed tests are green on this commit by themselves and in the gate. The three UNCAUGHT ones were run again one test at a time, with a green base.
- G-LAYER-HALF (LAYER is one Layer, not three): my tall stack catches it.
- G-BUFFER-REFUSED-KEEPS (the charge stays when the allocator refuses the stack's buffer): my allocator test catches it.
- G-SET-UNCHARGED-HEADER (the record's header not in the charge) passes mine too. The slack of the other constants covers those bytes, so it does no harm.

## Follow-ups
- **B-1a-A-F1** (PRE-RELEASE, the author's, executor's lane): nucleus-exec takes nucleus-mem's accounts; before R-1-A's ledger reaches the executor.
- **B-1a-A-F2** (PRE-RELEASE, tests): tie LAYER to what the buffer takes while it moves, and test the give-back when the stack's buffer is refused. G-LAYER-HALF and G-BUFFER-REFUSED-KEEPS judge it.
- **B-1a-A-F3** (PRE-RELEASE, words for the briefs of the cards named):
  - B-1a-B: `get`, `range` and `layers` cannot fail, but a spilled layer is read from a file. Decide their results before B-1c-C builds on them.
  - B-1d: a Chunk has 4 bytes (its `seq`) that a Commit has not. A write within 4 bytes of the longest record passes WriteTooLong here (0A000 today) and would fit no Chunk; the store would stop.
  - B-1c-B and the DDL cards: `record_len` counts the set's own ops. RequireCkpt, CreateTree, DropTree, Ddl and before-images must be added and checked before the append.
  - B-1c-B: `Body::Commit` takes a `Vec<Op>`, 64 bytes a row, which no charge names. The slack covered it in every shape I measured (at most 0.865 of the charge), but nothing guarantees it.
  - B-2e: `rollback_to` does not say which keys it visited, which C-T0 5.5 steps 2 and 3 need.
  - The first card that puts a StoreError into TxnError: StoreError has no Clone or Eq, which TxnError derives.

## Not run
The other 24 of the author's mutants; the write set on a real store with a real append; wasm32 at run time (built only); the move of nucleus-exec.
