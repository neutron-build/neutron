Card: S-OMEGA-6
Class: spec
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: claude-code session 9f384425-df5e-434d-bb2e-427396d6b7b4 (T3 Code review sub-agent, Opus 5.6) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the text, but it wrote S-OMEGA-5-F1 to F3, which this card closes
Date: 2026-12-26
Gate-exit: GATE EXIT=0
Commit: b4c08f82b772092fa226d281d7000e09a25e7771
Mutants: n/a (words only; the one new mutant is judged by argument, none was run in code by this gate)
Followups: S-OMEGA-6-F1, S-OMEGA-6-F2, S-OMEGA-6-F3, S-OMEGA-6-F4

## Verdict in brief

The ruling on W6 is right. I found no cycle in the code of d5e9c4dc, by reading; no model or test ran. S-OMEGA-5-F1 to F3 are closed in the sense I gave them. W1 to W5 say what `btree/droptree.rs` does, with two sentences that leave out a case. Four follow-ups, all PRE-RELEASE.

## Gate run

fresh-gate.sh run on a test machine by vm-gate, once, both hashes in full, 07:36 to 07:58. `fresh-gate: commit b4c08f82b772092fa226d281d7000e09a25e7771`, `fresh-gate: base 4b8776b509ad0d54f5d414cc3db34e626e19504c`, `fresh-gate: checks passed (5479 files hashed in 1.88 s)`, `run-tests: 163 of 163 ok in 1107 s`. Steps test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest, api-surface: `EXIT=0`; `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)`. Last lines: `GATE EXIT=0`, `vm-rc=0`.

## 1. Scope and Acceptance

One commit, one file, docs/S-STORE.md, 22 lines added and 16 removed. The card's sha256 is the one given to me. The 5 quick Acceptance lines pass in the card's worktree at the commit; the sixth is the gate above. By my own count §15 has 56 rows and 486 mutants, §15.1 has 213 rows, and every mutant that my count found in §15.1 is in §15.

## 2. S-OMEGA-5-F1 to F3

F1: *Damaged* compares with the same copies under a damaged `crc`, whatever that open answers. F2: both details of §2.2, and §2.1. F3: PAD-FROM-MAGIC in §2.1, I-WAL-KEY (*Used* and its list) and §15.1.

## 3. W6: may a page's load wait for its MapLeaf's?

Read at d5e9c4dc: `buf/pool.rs` (`pin_with_inner`, `restart_or_wait`, `load`, `end_load`, `create`, `wait_settled`), all of the acquisition in `buf/acquire.rs`, `current_ref_with` in `buf/cmap.rs`, the source look of `buf/step2.rs`; of `buf/evict.rs` only its module text and a search for waits.

- **The frame comes first: true.** Step P3 takes the frame and P4 publishes the page as `Loading`; both kinds of page go through this one path. A MapLeaf's loader that finds only a pending flip leaves at P3, with no MapLeaf in the table. So a published MapLeaf's load never waits for the flip.
- **What a published MapLeaf's load still waits on:** the page table's lock, its MapInner's latch, its own frame's latch, which only a `try_victim` can hold, and the device. MapInners are resident and their holders wait for no load. It needs nothing its thread's caller holds, so tree latches or the gate held there do not matter.
- **So the waits have two levels,** page and then MapLeaf, and the second waits for none. No ring.
- **Creations** publish their page as resident, never as being loaded. A creation that waits for a load holds its page's MapLeaf pinned, so that load finds it resident.
- **A chain's build or free under its leaf's latch, a leaf root's included,** waits for a page's load and through it for the MapLeaf's. Neither loader needs a tree latch.
- **The flip.** A nested acquisition answers a restart; the page's load ends and wakes its waiters before its thread waits for the flip. An acquisition under a gate hold evicts under that hold and does not meet this.
- **Restarts and failures.** A load that ends without its page leaves its frame an orphan; each waiter gives up its count and looks again.
- **The least pool.** The wait adds no frame: the waiter counts on the loader's frame, where loading the MapLeaf itself would take one more. §5.4's count is not touched. The nested acquisition can still wait for an unpin while its page is being loaded; that is older than this card and rests on that count.

**The fairness bound: right for loads that succeed, not complete.** Two loads are the most a waiter sees then. A load that ends without its page is not counted: its time is spent, and the waiter, or the page's loader, begins its own. A MapLeaf's load does so only on a device's error or damage, a page's also for a pending flip. Each other thread can add this once or so, and the flip cannot run while the gated waiter holds the gate. F1 has the words.

## 4. W1 to W5 against `btree/droptree.rs`

- **W1.** As built: `unlink` descends with `Safe::Unlink`, which lets go of what is above whenever the page is inner with a separator, so the path begins at the lowest page of two children or more. It pins every MapLeaf, removes cell 0, then frees the rest in path order. The sentence on operations that had named the root leaves out one that read the entry and had not yet validated it: it can be behind the step, finds the entry changed under the root's latch and stops ("Root names" (3)). F2.
- **W2.** As built: `step` runs `unlink`, and on `Last` a second operation, `finish`.
- **W3.** As built: bit 8 of the entry's state word, set by a compare-exchange from `dropping`, given back by `DropWalk`'s drop.
- **W4.** Right for this build, whose walk stops at a chain. §6.8's "Chains first" deletes entries in steps of their own, so with A-7b-D an image can also lack entries. F3.
- **W5.** `Walked` is `must_use`, and `Skipped` has the three fields named.

The gate of that code had no verdict when I wrote this. A finding there that changes the step's path, the claim or `Walked::Skipped` takes W1, W3 or W5 with it.

## 5. The rest of S-STORE

I searched every sentence that speaks of a page being loaded or of a wait for a load. None contradicts the new ones. §6.8 step 2 opens with "bottom-up", which is the order of the steps; W1's "top-down" is the order within one. §5.3's "no storage call yields ... while it holds a page being loaded" stands: the new wait is a block, and in a cooperative mode no other task can be found loading. I-LATCH's row does not say that a loader waits for no load, so it needs no change.

## 6. Follow-ups

**S-OMEGA-6-F1 (PRE-RELEASE, words).** §5.3 "The fairness bound", behind "whichever thread loads it,": add "and, for each load that ends without its page or its MapLeaf (a device's error, damage, or a thread that must wait for the flip), the time that load took, after which the waiter looks again and may load it itself,".

**S-OMEGA-6-F2 (PRE-RELEASE, words).** §6.8 "Unlink": replace "An operation that had named the root while the tree was `live` is ahead" by "An operation that had validated the root's name (below) while the tree was `live` is ahead", and add at the end of that sentence's text, before the card's name: "; one that had only read the entry finds it changed under the root's latch, and stops".

**S-OMEGA-6-F3 (PRE-RELEASE, words, with A-7b-D).** §14 step 6: replace "whole but for pages already freed" by "whole but for pages already freed and chain-bearing entries already deleted with their chains (§6.8 step 2)".

**S-OMEGA-6-F4 (PRE-RELEASE, a test, for A-7b-C-TRACKER).** Nothing runs the wait that the ruling allows. Under the interleaving harness: two threads load two pages of one MapLeaf that no frame holds, one of them a chain's build under its leaf's latch, once with a flip pending and once with the MapLeaf's read failing. Every schedule ends, and the tracker, which must still refuse a wait of a MapLeaf's loader for any load, reports nothing.

## 7. A-7d-W1's card (b8efaba2)

Yes: ruling 6 with `zeros_mend_no_torn_lsn` and TRUNC-MAGIC-TRUSTED answers my point about `truncate.rs`. The exception goes, the fixture builds exactly the torn `lsn` that zeros can mend, and the mutant puts the exception back. By reading the card; the test does not exist yet.
