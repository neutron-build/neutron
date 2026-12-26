Card: S-PSI
Class: spec
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 Code review sub-agent nv3-S-PSI-gate-1 (Opus 5.6, claude-code session f10c7aa4-9e81-4716-9044-7f79b4cea7cf) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the text
Date: 2026-12-25
Gate-exit: GATE EXIT=0
Commit: 2606877c3ed024c2997e5a234c2816e48238574f
Mutants: n/a (words only; the 18 new mutants are judged by argument in section 4, none was run in code by this gate)
Followups: S-PSI-F1, S-PSI-F2, S-PSI-F3, S-PSI-F4

## Verdict in brief

Each edit says what its source has shown. None changes a rule silently, and I found no contradiction with C-T0 or C-T6-rehost. Every changed number is right. What is left: a sentence of R-1-memory that is untrue for small tables, incomplete *Needs* cells, one question for the open's fall-back, and some words.

## Gate run

fresh-gate.sh run on a test machine by vm-gate, base given by hash. `fresh-gate: commit 2606877c3ed024c2997e5a234c2816e48238574f`, `fresh-gate: base 6f9c89405cf512cb82ac2afc5b4317a988482f43`, `fresh-gate: checks passed (5327 files hashed in 1.74 s)`, `fresh-gate: 2 file(s) matched through their eol conversion`, `run-tests: 129 of 129 ok in 753 s`. Steps test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest and api-surface: `EXIT=0`; `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)`. Last lines: `GATE EXIT=0`, `vm-rc=0`, then the machine's end line.

Two earlier vm-gate runs are no result. In the first, `btree_harness` died by signal 9 at 4/129 (6,082 MB; the machine's memory, by the orchestrator's reading of the kernel's report), and I stopped it at 55/129. The second ended with 97 before the gate began (`invalid refspec`, a fault of the tool, mended since). Two laptop jobs were stopped before their gate began.

## 1. Scope and Acceptance

Only docs/S-STORE.md and docs/R-1-memory.md change. The card's script, and separately the card's own 51 + 17 blocks, turn the Base into the committed files byte for byte. The 11 Acceptance lines other than gate.sh pass on a fresh `--no-local` clone; the twelfth is the gate above.

## 2. The edits against their sources

- **§9.2 item 4 (read hardest).** It leaves no sleeper unreached. The mark is made once; a sleeper tests it under the mutex that the broadcast takes; so a broadcast that began after the mark reaches all, and a later one adds nothing. Until one has ended, refused calls still broadcast. The six rules agree with `wake_after`, `told` and `broadcast` at 25e82ff2. One clause says more than the code does (S-PSI-F4 (a)). A broadcast under a held page latch is settled elsewhere by ruling.
- **§13 step 0.** Enough and not too much. An apply ends its gated operation before the frontier moves, so the frontier can move while step 0 holds the gate. A chunked transaction that ends with no marker may still leave the set between the two: §12.6 does not need it.
- **§14 step 2, §5.3, §6.8.** A sound store cannot be refused: a root is mapped before its entry exists, is never null, and shares no LPID with a directory page. Kinds 1 to 3 and XX001 for others are C-T6-rehost §2.4's. XX001 for a leaf and a table that differ fits §9.2, since damage read from the device can cause it.
- **§13 step 2, SLOT-NO-RECHECK.** The reason holds. A writer frees a MapLeaf's old home of epoch `k` only if the list holds a record for it or the map phase has taken it. A home from the open and an image ref's slot are freed by step 6 alone. So a chosen slot freed before the read always comes with a record, which the re-check finds.
- **S-CHI-F1 and F3.** Both cases are in `t_step2_record` and `t_step2_record_order` at the base; (a) to (e) say what verdict S-CHI asked.

## 3. R-1-memory

Worked again with my own script: `R_file` 364,472 (also from its parts) and 15,619,128; pool 48,754,760 and 7,617,817,544; `F` 5,859 and 915,603; `R_EPOCH` 185 and 28,615; `H` 169 and 10,727; `R_MAP` 1,553 and 243,195; `R_file` 106, 356 and 15,253 KiB; `B_min` 3.00, 8.44 and 40.88 MiB; 1.6%, 1,600 MiB and 1,250 KiB. All agree. No old number is left outside the Status line and the Changelog.
The author's measuring programs, compiled and run again: 79.1 to 84.9 bytes an entry, 98.2 at worst from 256 trees on.

## 4. Sections 15 and 15.1

My own checker: 51 rows; 412 mutants (394 + 18), none lost; 203 rows of §15.1 (199 + 4); 24 judged only on Phase B cards (25); one new test name. Each new mutant stands in one invariant's row, is defined in bold once, and is judged for that invariant. The mutants of the four moved rows moved with them and nothing else did. The 15 test names of row A-4c-F1 exist at 25e82ff2.

The mutants shown only in their authors' or a gate's own runs, by argument:
- **FLIP-NOT-ANNOUNCED** is a real loss: the commit above `T` is forgotten, the start is taken too high, and a crash loses an acked commit. The test moves the frontier in just that window and compares with the stream itself.
- **CREATE-TREE-SPLIT**: a flip between the two operations gives an image that maps a page no entry names. `create_tree_beside_a_checkpoint` runs a flip beside CreateTrees and refuses such an image. `t_create_tree_images` flips only between whole calls, so the text is right to name the second test.
- **LOAD-, SETTLED-, UNHELD- and CELL-MARK-OUTSIDE**: mark and broadcast fall between the test and the sleep, and the waiter sleeps on. As the row holds back what it waits for, that is a deadlock, which the harness reports in some schedule.

A-7c can judge the first and A-7b-B the second; A-4c-F1-F2 can judge the four.

## Follow-ups

**S-PSI-F1** (PRE-RELEASE; words, the next R-1-memory draft; ruled already). §5.2 says "An entry's charge bounds the table's bytes per entry at any instant". With C-T0's two numbers in each entry that is untrue up to 51 trees (2,304 bytes over at 16 trees in `m2.rs`), and, with the 16 shards counted, 3,856 bytes over once every entry is gone (`m3.rs`). The fixed 4 KiB in `R_fixed` closes it; the words are in A-7b-draft/SPEC-WORDS.md B7.

**S-PSI-F2** (FIX-NOW; words, the next S-STORE card, before A-7b-C is launched). *Needs* cells of §15.1. `t_root_name_reuse`, `t_dir_root_no_stall` and `t_height_bound` (c) at A-7b-C name A-7b-B but not A-7b-N, whose root names in the ordinary operations and in S4's step they use; six or more of the first row's mutants lie in that code. The new row I-LINK-ATOMIC at A-7b-B lacks A-4c0 (the harness), A-4c (the tracker) and A-7b (the images' free set); `t_poison_wakeup_race` at A-4c-F1-F2 lacks A-4c0. A-7b-N has no row of its own yet.

**S-PSI-F3** (FIX-NOW; a decision for the S-STORE card before A-7d). §14 step 2 now refuses an entry's root that is null, has no map position or is a page of the directory. Step 4a falls back only for a failed §3.3 check or a decoder's refusal, and "nothing else falls back on its own". The text does not say which these refusals are. Card A-7b-B's ruling 7 leaves the store unmarked so that step 4a can open the previous image, so it takes them for integrity failures. Say so, or say that they are not.

**S-PSI-F4** (PRE-RELEASE; words, any later S-STORE card). (a) §9.2 item 4: "so does a diagnostic that makes the mark". `image_slot` does; `frame_info`, `frame_of` and `slot_use` return the error and broadcast nothing, and `set_slot_hook` drops it (A-4c-F1-F1). Say which are meant, or leave them to the refused call that covers a silent mark. (b) §13 step 0: "So no reservation ... falls between" now follows the frontier's sentences and has lost what it concludes from. (c) §14 step 2 refuses a null `dir_root`, which §2.2 has made not well-formed before the open gets there. (d) R-1-memory §3's root-table row still gives card A-7b, and S-STORE's reading sentence covers only "this file".

## Not run

No store code and no mutant in code beyond the gate's own test run. The six mutants of section 4 were judged by argument, the prototypes of A-7b-B and A-7c-B read only where the words rest on them. `flip_against_a_model`, `dir_race` and the coming `t_poison_wakeup_race` form were not run.
