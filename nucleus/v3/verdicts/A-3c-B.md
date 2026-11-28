Card: A-3c-B
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-5 (max)
Gate-session: claude-code session 00df6e79-ae0f-4ac1-aff2-a2e555c404f6 (T3 Code review sub-agent, delegate task a76d24d4-cf59-42c4-a04e-62c8b2a69437, "Gate A-3c-B (tier R, Opus max)"; the P gate of record for A-3c-B, tier R, effort max; requested by T3 thread 45584af2-e651-490e-862c-3402320cffa3; independent: this agent wrote neither the card, the GLM 5.4 first pass (to 211a68ed), nor the Opus review-and-finish (six commits to 2023bd6a), and is not the orchestrator)
Date: 2026-11-28
Gate-exit: GATE EXIT=0
Commit: 2023bd6aa3006f9fbfbcc6405c15a3aa8d56a35d
Mutants: card rows 1-31 (52 forms), each on two fresh extracts: all caught; every deterministic harness kill fails 1000/1000 on both. Exceptions, as ruled: row 2's parenthetical form survives _invariant (equivalent) and is caught by _read (fs_race.rs:323) and raise_contexts (fs_unit.rs:233); row 6 fails poison_wait_flip 1000/1000 (Deadlock) and leaves t_poison_wakeup_race_flip at 0/1000 (E-1); row 7's broadcast half fails poison_wait_load 441/1000 (sampled, share met, replayed) and fail_stop_order deterministically | sweep 558 over every added site (categories 1-7, plus poison.rs, fault.rs, latch_with and notify_all_under): 210 caught deterministically on both runs, SW-N2 sampled, SW-L1 a repeatable hang (seam removed), SW-M06 not constructible; 330 equivalent (grouped); 15 findings for A-3c-B-F2 (the per-guard panic protocol, a gated PoolStarved, gated load failures at P7, the short read and the read error) | own: OWN-2, OWN-5, OWN-6 and OWN-10 caught; OWN-1 sampled (225-671/1000 on five waits); OWN-3 and OWN-8 findings (A-3c-B-F2); OWN-4, OWN-7, OWN-9 and OWN-11 equivalent | ruling (e): A-3a-F2's four mutants -> create_freed_poison (buf_race.rs:1296), both runs | other suites: A-3c's harness kills still 1000/1000 (row 37: 999 V and 1 S, as recorded), A-3b's at their recorded indices | probes: base 95,737/4,637; tip 120,493/132,520; the mark as a non-scheduling atomic 95,737/4,637
Followups: A-3c-B-F1, A-3c-B-F2

## Verdict in brief

**MERGE-WITH-FOLLOWUPS** on `2023bd6aa3006f9fbfbcc6405c15a3aa8d56a35d`.

- The fail-stop protocol is right against S-STORE 7.25 §9.2 items 1–5, its mutex and panic clauses, the error table and §15 I-FAIL-STOP. It also matches the card's Work 1–13 as ORCHESTRATOR AMENDMENT 1 widens Touch only. The mark comes before the first release at every raise site that any thread can observe. Every acquisition checks the mark before and after. Every wait of `buf` has the mark in its predicate, and its park report fires under that wait's own mutex. The broadcast reaches every condition variable of `buf` through `notify_all_under`, poisoned mutexes included.
- The fresh gate is green on its first run: `GATE EXIT=0`.
- All 31 card rows (52 forms) are caught on two fresh extracts each. Every deterministic harness kill fails 1000 of 1000 executions on both extracts. The three exceptions the brief names are ruled below in (a), (b) and (c).
- The systematic sweep, the gate's own mutants and the other suites' kills are summarised under "Mutation evidence".
- No defect blocks the merge. The follow-ups are one spec batch (A-3c-B-F1, through row SSTORE-NEXT) and one test card (A-3c-B-F2).

## Gate run

The scaffold's `fresh-gate.sh` and `git-env.sh` were extracted per GATE-PROMPT step 1, through the shallow `--no-local` clone. The printed scaffold id was `fe8418ffccdb6443263bd98f77b70f266fbffc37`, and there was no `EXTRACT FAILED`.

The gate ran once, at once, from 05:17:23 to 05:44:54, with:
- `systemd-run --user --scope --quiet -p CPUWeight=10000 --`, which worked;
- `CARGO_TARGET_DIR=~/.cache/nv3-target/gate-A-3c-B`;
- the full commit id.

Verbatim:

```
fresh-gate: commit 2023bd6aa3006f9fbfbcc6405c15a3aa8d56a35d
fresh-gate: base fe8418ffccdb6443263bd98f77b70f266fbffc37
fresh-gate: checks passed (5020 files hashed in 2.69 s)
fresh-gate: 2 file(s) matched through their eol conversion
STEP test EXIT=0
STEP clippy EXIT=0
STEP fmt EXIT=0
STEP deny EXIT=0
STEP wasm32 EXIT=0
STEP core-paths-selftest EXIT=0
STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)
STEP api-surface EXIT=0
GATE EXIT=0
```

- stderr was empty.
- No known load or zombie row (FAST-TRACK §3) failed, so no re-run was needed.
- The extract was removed afterwards.

The scratch, logs and tools are in `~/.cache/nv3-review/gate-A-3c-B/`:
- `notes.md`, the running log;
- `fresh-gate-run1.{out,err,meta}`;
- `results-*.jsonl`, `card-summary.txt` and `logs/`;
- `tools/`: `run.py` and `run2.py`, this gate's own runners (`run2.py` runs the built test binaries directly); `spec_card.py`, the card rows as this gate's exact edits; `gen_sweep.py` with `sweep_index.tsv`; `spec_sweep2.py`; `spec_phaseb_trim.py`; `spec_phasec.py`; `classify.py`; `spec_other.py`; `spec_e.py`; `spec_probe_z.py`.

**Scope.** `git diff nucleus/v3-scaffold...HEAD --stat` lists 28 files, all under Touch only as ORCHESTRATOR AMENDMENT 1 extends it:
- `src/lib.rs`, `store.rs`, `poison.rs` (new), `sync.rs`, `latch.rs`;
- `src/buf/` (new `fault.rs`; edits to `acquire`, `cmap`, `evict`, `frame`, `gate`, `lpids`, `mod`, `pool`, `slots`, `sync`, `wb`);
- `tests/buf_{evict,latch,model,pin,race}.rs`, `tests/wb_unit.rs`, `tests/wb_support/{fail.rs (new), mod.rs}`, `tests/fs_{unit,race,harness}.rs`.

Nothing is protected. The amendment's backup (`~/.cache/nv3-review/A-3c-B.card.pre-amend1.local.md`) differs from the card only in Touch only, Limit 7 and Acceptance line 10.

**Acceptance.**
- Lines 1–8 are inside the fresh gate's test, clippy and wasm32 steps.
- Lines 9, 10 and 11 exit 0 when run by this gate on a fresh `--no-local` clone of the card branch at `2023bd6a`.
- Line 12 is the fresh gate.

## Correctness review

Read against S-STORE 7.25: the error table; §9.2 whole; §15's preamble, "The interleaving harness" and "Timed waits"; I-FAIL-STOP. Read also against the card's Work 1–13, Limits 1–11 and "For the gate".

- **Work 0.** No STOP.
  - The base's `src/` (f7e6c715) is byte-identical to a53cb1de: `git diff a53cb1de f7e6c715 -- …/src` is empty, so J1–J11 are A-3c's merged items.
  - S-STORE on the base and the scaffold is draft 7.25 (S-NU only changed S1).
  - `src/sync.rs` on the base is A-4c0's.
- **`poison.rs` (Work 2).**
  - `Sqlstate`, `code()`, the two predicates, the private encoding and `from_mark` are as written.
  - `sqlstate()` is one exhaustive `match` with no wildcard. Arm by arm against the error table and Work 2.2: `Io` 58030, `Corrupt` XX001, `ValueTooLarge`/`KeyTooLarge` 54000, `OutOfRange`, `Invalid`/`Poisoned`/`Internal` and `Restart` `ENGINE_INVARIANT`, `PoolStarved`/`OutOfMemory`/`BelowMinimum` 53200, `Env(NoSpace)` 53100, any other `Env` 58030, `Stopped(c)` `c`.
  - `mark` is one compare-exchange from 0 on the facade atomic. `raise` passes `Restart` and `Stopped` through. Otherwise it marks on any-context, or on `Operation` and one of the five.
  - The context rule matches §9.2's list. `Context::from(&Hold)` is `Operation` iff the hold carries the gate. Dirty evictions, the slot allocator, LPID allocation and free, growth and `fail_stop` raise as `Operation`; client reads raise as `ClientRead`.
  - `thread_panicking` is the one `std::thread` use outside the sync layer (Limit 3).
- **`sync.rs` (Work 9.2): `notify_all_under` is the three lines Work 9.2 gives.**
  - On a sound mutex it notifies under the mutex.
  - On a poisoned one, std's `lock` returns `Err(PoisonError(guard))` once the mutex is acquired, and the facade drops that guard, so the notify follows an acquire and a release. shuttle-std 0.1.5's `Mutex::lock` (`src/sync/mutex.rs:72–90`) takes its semaphore permit before it reads the inner mutex's poison, so both backends match F5's new paragraph.
  - No wake-up can be lost on the poisoned path. A poison is permanent; every later take returns `Poisoned` without a guard; every waiter that tested its predicate under the mutex before the call slept, and so released the mutex, before the call could acquire it.
  - No line is removed, no `Primitives` method is changed, and there is no `cfg` (Limit 4).
- **`latch.rs` (Work 9.1): `latch_with` is W3 exactly, with one difference.** After a queued arrival it drops the internal mutex, calls `on_queued`, re-takes the mutex and enters W3's loop. The loop re-checks `may_grant` before its first wait, and releases wake with `notify_all` (`release_held`), so a release in the window is not lost. `latch` is unchanged (Limit 5).
- **The mark before the first release (Work 4).** I read every function `buf` edits for a release between an error's creation and its `raise`; the sweep's category (4) below checks the reorderings. Every observable site raises first. Three sites raise after a release that no other thread can observe (NITs 1 and 2):
  - P8's short read and P9's verify failure drop the Loading frame's latch first. Only a `try_victim` can touch that latch, and it backs off from a frame that is not `Resident`.
  - `entry_of` raises `map_ref`'s error after dropping the MapLeaf's latch and pin. That error is unreachable by construction, since its entry index is below the fanout and the page is a full page.
- **The checks (Work 5).**
  - Every entry point in Work 5's list checks the mark before it acts.
  - Every acquisition checks again once it holds what it acquired, through `raise_count`, `stop_frame`/`stop_if_marked`, the frame latch's own after-check, the gate's grants, `take_then`, `SlotAlloc::alloc`'s after-check and `alloc_lpids`' after-pins check. Each gives back what it took on a mark.
  - E4 checks again immediately before `write_at`.
  - The diagnostics in Work 5's "not checked" list check nothing, and raise their own errors.
- **The waits (Work 6).** Six waits carry the mark in their predicate, read under the wait's own mutex on every round:
  - the load wait;
  - `wait_settled`;
  - A7 (`wait_unheld`);
  - G4's two waits (so `wait_for_flip`);
  - `take_then`.

  Each fires its park report under that mutex immediately before the condition-variable wait. Exits on the mark undo what they registered (count, `unpin_waiters`, `waiting_exclusive` with `notify_all`, `waiters`). The frame latch's wait is A-4c's, as the card says.
- **The broadcast (Work 3.6).**
  - It fires `PoisonBroadcast` before taking any mutex.
  - It then notifies `settled` and `unheld` under the table mutex, the gate's `changed` under the gate's mutex, and every map cell by index over the node list, cloning each `Arc` under the list's mutex and releasing it before the cell's. It never holds two of these mutexes.
  - Apart from the frame latches (A-4c's), these are all of `buf`'s condition variables. The free-set lock, the slot mutex, the write counter, the hook slot and the fault slot have none.
- **The `Drop`s (Work 3.8 and 7).**
  - `Pin`, `FrameReservation`, `GateHold` and `FlipGuard` mark when panicking, release, and broadcast when panicking.
  - On a poisoned mutex they raise and broadcast: `lock_table_or_stop`, and `gate_lock`'s raise with the `Err` arm's broadcast.
  - `TableGuard`, `FreesetGuard`, `LatchShared` and `LatchExclusive` carry `MarkOnDrop` first and `BroadcastOnDrop` last. So `SharedGuard`, `ExclusiveGuard`, `VictimGuard`, `CreatedPage` and `HeldPage` follow the protocol too.
  - `LeafParent` marks only, as Work 3.8 says.
  - No hook fires while a thread is panicking (`fire` and the slot hook return first).
- **Work 8 (acquire).** The early `FlipPending` answer is gone; A6′ alone answers it. Rows 24–26 pin it.
- **Work 10–11.** The two one-shot seams raise through `raise` with the site's context. The hook points sit where Work 11's table says, and `TableLocked` and the park reports are the only firings under a `buf` mutex (OP-B11).
- **Code rules.**
  - The diff adds no `unsafe`, `unwrap`, `expect`, `panic!`, `debug_assert!`, `todo!` or new yield; acquire's yield is still `yield_unless_in_load`.
  - The fresh gate's clippy step (`-D warnings`, the workspace's `unwrap_used`/`expect_used`/`panic`/`missing_docs`) passed.
  - No helper outside a `#[test]` function in `fs_unit`, `fs_race`, `fs_harness` or `wb_support/fail.rs` uses `unwrap`, `expect` or `panic` (Limit 8).
- **The tables are independent.** `sqlstate_table`'s and `raise_contexts`' expected codes and classes are literals in the tests, not calls into `poison.rs`. `sqlstate_table`'s `match` has no wildcard.
- **The races.** In each OS-thread test, the paused party holds what the test names, and the controller makes no pool call that could block on it. In particular, `poison_stops_eviction_write`'s `fail_stop` and broadcast take only mutexes the paused evictor does not hold. Each test releases, joins and only then asserts.
  - In `_invariant`, `LatchQueued` fires only after the latch enqueued R.
  - In `_mutex`, S's `TableLocking` comes while H is paused inside the lock, and whichever thread takes the poisoned mutex after H's panic meets `Poisoned`.
- **`TablePoison`.** It is `Shuttle` in every call. Once switched, it acquires, releases and reports `Poisoned` on the table's mutex (`lock`, `try_lock` and after a `condvar_wait`), which is what std and shuttle do with a mutex a panic poisoned, with no panic under the harness (SF-B9). Its type-name match is live: rows 17 and 18 deadlock 1000 of 1000 executions, while the no-edit control fails none of 1000.
- **The merge.** The scaffold moved to 08bbd9fa during this gate (NB-1 and C-2-SPEC), touching no file under `nucleus-store`, `nucleus-env`, `docs/S-STORE.md`, Cargo or `scripts/`. `git merge-tree` merges the tip onto it cleanly (tree e756b18f).

## Rulings

### (a) ESCALATE E-1: accepted; FLIP-WAITER-UNWOKEN is judged here on `poison_wait_flip`

**E-1's argument is right.** §9.2 item 3 defines FLIP-WAITER-UNWOKEN as "the broadcast does not reach that wait's queue" and judges it on `t_poison_wakeup_race`'s flip-waiter variant. In that variant (§15 I-FAIL-STOP, case (k)), the poisoner T2 is a gated operation holding the gate shared. Its failure ends with `fail_stop(err, g)`, and `GateHold`'s drop (G3) notifies the gate's condition variable under the gate's mutex. That is the very queue the broadcast would reach, and T1 sleeps on it in `wait_for_flip`. S1 is woken too: it is now grantable, its after-check (`grant_exclusive`) meets the mark, and it gives the gate back and calls `notify_all`. So T1 re-tests, meets the mark and returns XX001, whatever the broadcast does.

Measured, mutant C06 (the broadcast skips `(gate, changed)`), each on two fresh extracts:
- `t_poison_wakeup_race_flip`: 0 of 1000 failing on both. The form cannot fail it.
- `poison_wait_flip`: 1000 of 1000 failing, all `Deadlock`, on both.

**`poison_wait_flip` is a sound judge.**
- The poisoner holds no part of the gate (`fail_stop(…, ())`).
- The controller keeps its shared hold until both W (`wait_for_flip`) and S1 have returned.
- Both waiters' park reports fire under the gate's mutex before the poison.

So only the broadcast can end either wait. The same test also fails, 1000 of 1000 on both extracts, under C16c (BROADCAST-SKIPS-GATE, `Deadlock`), C22 (FLIP-WAIT-NO-MARK, `Deadlock`) and C07d (WAIT-NO-MARK-GATE, `Violation`). The orchestrator's routing, which cuts the card on its default, stands.

**The proposed spec text is endorsed, with two refinements, for SSTORE-NEXT (follow-up A-3c-B-F1):**
1. The client read's pin must hit a page that is resident and is not `L`. The read variant's seam fires in P2 (a), and `L` is not resident at that point of case (k).
2. The pass condition should name the order that makes the kill deterministic: "T1 returns XX000 before T2 is released". It should not order S1's return after T2's release. S1 is woken by the same broadcast and leaves on the mark while T2 still holds the gate shared.

Under the mutant, T1 and S1 would then sleep on while the controller holds T2, which the harness would report as `Deadlock` in every execution: the mechanism `poison_wait_flip` shows. This is reasoned from the proposed text; this gate did not build that variant.

### (b) Row 2's parenthetical form: acceptable; equivalent on `_invariant`

**S-STORE defines INVARIANT-NOT-POISON in its sentence form:** "an engine invariant violation returns its error without the mark" (§9.2). The card's row 2 sentence, "`raise` marks nothing for `ENGINE_INVARIANT`", is that form.

**The parenthetical is a narrower code form.** Work 2.1 also puts XX000 in `poisons_in_operation`. So removing only the `poisons_in_any_context` term leaves every XX000 raised in `Context::Operation` marked, and drops the mark only for an XX000 raised in a client read. `_invariant`'s XX000 comes from the `EvictWritten` seam inside A-3c's own dirty eviction. That is an `Operation` context (§5.6 lists every dirty eviction as a gated operation; Work 10), and §15.1 requires it ("on A-3c's own dirty eviction"). So the parenthetical form cannot fail `_invariant` by construction.

Measured, on two fresh extracts:
- **C02p (parenthetical):** `_invariant` survives on both; `_read` is caught at `fs_race.rs:323` and `raise_contexts` at `fs_unit.rs:233`, both runs.
- **C02w (sentence):** caught by `_invariant` at `fs_race.rs:231` and by `_read` at `fs_race.rs:323`, both runs.

INVARIANT-NOT-POISON is therefore judged here in the spec's form. NIT on the card's parenthetical (card text).

### (c) Row 7's broadcast half: acceptable as a sampled kill, with a deterministic kill beside it

S-STORE §15 lists "POISON-LOST-WAKEUP's broadcast-before-mark form" among the six kills card S-THETA's gate named as resting on a sampled exploration. §15's bar for such a kill is the share card A-4c0 states (`SHARE_PERCENT` 5%), shown with its first failing execution replayed.

Measured, mutant C07f (F3 before F1), on two fresh extracts:
- `poison_wait_load` fails 441 of 1000 executions on both, all `Violation`. The first failure is execution 6; it replayed, and the share is met.
- `fail_stop_order` fails it deterministically at `fs_unit.rs:780` on both.

It cannot fail every execution. Under the mutant, the waiter's re-test races the poisoner's raise across a window that holds no hook point. A pause at `PoisonBroadcast` comes before the notifies and so does not help, and no code point lies between the broadcast's last notify and the raise.

So the form meets the spec's sampled bar, and the card's "every execution" wording for this half overstates it (NIT, card text). The order itself, F1 before F3, is pinned deterministically by `fail_stop_order`, together with F2's place (C15 and SW-F01/F02 below).

### (d) The two `harness_unheld_*` caps, 100,000 → 250,000: a legitimate stated cap, not a weakened test

**§15 allows it.** §15 gives an exhaustive exploration "every schedule of its fixture, which passes only if the search ends within a stated cap of executions". S-KAPPA's rule forces exhaustive exploration only on a fixture whose search ends within the harness card's cap (100,000), whatever cap the test states. The harness's own doc says a test's stated `Explore::Exhaustive` cap "is within which its search must end for it to pass".

**Nothing is weakened.**
- Both searches still end, and every schedule is explored.
- No schedule is dropped and no assertion is changed.
- The guard `report.executions < UNHELD_CAP` keeps the "search ended" check.
- The only alternative §15 offers past the cap, a sampled form at the floor, would be weaker.

**The probe confirms the cause.** These are measured counts, each a complete search:

| Build | `pin_drop` | `failed_load` |
|---|---|---|
| Base f7e6c715 | 95,737 | 4,637 |
| Tip | 120,493 | 132,520 |
| Tip with the mark as a plain std atomic the checker does not schedule (probe Z, two runs) | 95,737 | 4,637 |

So the growth is entirely the mark's reads, which §15 requires to be scheduling points: every atomic of store code goes through the sync layer, and Work 2.3 makes the mark a facade atomic.

The suite's own kills on these tests still land (other suites, below). The cost is run time: `failed_load` went from 7 s to about 200 s alone under load (NIT under (f)).

### (e) The three restructured existing tests: each a true consequence of fail-stop; nothing weakened

ORCHESTRATOR AMENDMENT 1 puts both files in Touch only, and Limit 7's text names exactly these three changes. Acceptance line 10 passes on a fresh clone.

- **`buf_latch::frame_latch_pinned`.**
  - `latch_info` of a frame past the pool is an engine invariant violation, and Work 4 makes it a poisoning XX000. Every later latch call is then `Stopped`.
  - The probe moved, unchanged, to the end of the test, and an assertion of the class `InternalError` was added.
  - Every other assertion runs before it, as before. A-3b's row 5, FRAME-CAPACITY-ONE, which this test kills, is re-run under "Other suites".
- **`harness_unheld_pin_drop` / `_failed_load`:** see (d).
- **`buf_race::create_freed_poison`.**
  - Under Work 7, a panic under `g`'s latch marks the store. A creation started after it is refused at its entry check and never reaches the freed branch the test is about.
  - So the panic moves to `FreedClaimed`: after the claim, before the creation latches `g`, in another thread that pins `g` and latches it. The creation's latch is then granted on a marked store, and Work 5's after-check refuses it before it touches the poisoned cell.
  - The error changes from `Poisoned` to `Stopped(InternalError)`, which is Work 5's order. Every mirror assertion and the one `Unpinned` record are kept, and class assertions are added.
  - **Its kill power is intact.** A-3a-F2's and A-3a-F2-F1-F1's four named mutants each fail it at its record assertion (`buf_race.rs:1296`) on two runs, and the no-edit control passes:
    - FREED-STAYS-CLAIMED and GIVEBACK-AFTER-PIN-DROP: the record reads `freed: false`.
    - UNPINNED-BEFORE-LOWER: `pins: 2`.
    - UNPINNED-UNDER-MUTEX: `Err("Unpinned fired holding the table mutex")`.

### (f) Run time over Limit 9: a NIT, not a defect

**Measured, the gate's fresh run (loaded host, CPUWeight 10000):**
- `fs_harness` finished in 274.99 s, within its 300 s budget.
- `fs_unit` 0.10 s and `fs_race` 0.09 s, within 60 s together.
- Seven `fs_harness` tests passed 60 s inside the binary's parallel run: `poison_mutex_waiters`, `poison_wait_gate_shared`, `poison_wait_load`, `poison_wait_settled`, `poison_wait_unpin`, `t_poison_before_unlatch` and `t_poison_wakeup_race_flip`.
- The worker's single-test times on a lighter host: `poison_mutex_waiters` 81.43 s alone (over 60 s); every other test under 50 s.
- `buf_latch`'s two capped tests take about 180–200 s each alone under load.

**Ruling.** Limit 9 is the card's own budget, and its text gives the answer to an overrun: "report it and never lower a stated bound, cap or execution count to fit". The overrun changes no result. The fresh gate's test step passed, and FAST-TRACK §2 keeps REWORK for defects. NIT.

**The review's proposal to build the pinned fixtures clean in place (seal plus `mark_written`, no eviction write and reload)** is acceptable as a later test-only change, on three conditions:
1. `poison_mutex_waiters`' `L` keeps a real written home, since T1 loads it.
2. The fixture stays "pins by `pin_page`, none dirty".
3. No page built that way is evicted or loaded again on any path of the scenario, because its map entry would name a slot never written.

It is not required for this merge.

## Mutation evidence

Each mutant was one exact edit set, applied by this gate's own runner (`tools/run.py`; later passes used `run2.py`, which runs the built test binaries directly) to its own fresh `git archive | tar -x -m` extract of the tip, with `nucleus/v2` beside `nucleus/v3`. Each had its own `CARGO_TARGET_DIR`: a copy of a pristine target with every `nucleus-store` artifact and the incremental state deleted (each build log shows `Compiling nucleus-env` and `Compiling nucleus-store`). Only the named binaries ran, at most six mutants at once.

`fs_harness` and `wb_harness` were built with `check` shadowed by a census instrument (`harness::kill_evidence`): every execution of the stated exploration is counted by class, and the first failure is replayed. No such file reached a commit.

**Controls (no edit), before the mutants:**
- The six fast binaries passed twice.
- `fs_harness` passed twice under the census, every seed failing 0 of 1000, in 423.94 s and 220.08 s under the gate's load.

**The card's 31 rows (52 forms), each on two fresh extracts.** Each harness kill below is a census count; a `file:line` is the assertion that failed. Every result is identical on the two extracts.

| Row | Form | Result |
|---|---|---|
| 01 | POISON-AFTER-UNLATCH | `t_poison_before_unlatch` 1000/1000 Violation |
| 02w | INVARIANT-NOT-POISON (sentence: nothing marked for ENGINE_INVARIANT) | `t_poison_before_unlatch_invariant` fs_race.rs:231; `t_poison_before_unlatch_read` fs_race.rs:323 |
| 02p | INVARIANT-NOT-POISON (parenthetical: any-context term removed) | `t_poison_before_unlatch_invariant` survives; `t_poison_before_unlatch_read` fs_race.rs:323; `raise_contexts` fs_unit.rs:233 |
| 03 | PANIC-UNPOISONED | `t_poison_before_unlatch_panic` fs_race.rs:256 |
| 04 | INVARIANT-AS-CORRUPT | `t_poison_before_unlatch_invariant` fs_race.rs:228; `t_poison_before_unlatch_panic` fs_race.rs:256; `t_poison_before_unlatch_read` fs_race.rs:322; `t_poison_before_unlatch_mutex` fs_race.rs:366; `sqlstate_table` fs_unit.rs:140 |
| 05 | MUTEX-POISON-IGNORED | `t_poison_before_unlatch_mutex` fs_race.rs:366 |
| 06 | FLIP-WAITER-UNWOKEN | `poison_wait_flip` 1000/1000 Deadlock; `t_poison_wakeup_race_flip` survives 0/1000 |
| 07a | WAIT-NO-MARK-LOAD | `poison_wait_load` 1000/1000 Violation |
| 07b | WAIT-NO-MARK-SETTLED | `poison_wait_settled` 1000/1000 Violation |
| 07c | WAIT-NO-MARK-UNPIN | `poison_wait_unpin` 1000/1000 Violation |
| 07d | WAIT-NO-MARK-GATE (both G4 waits) | `poison_wait_gate_shared` 1000/1000 Violation; `poison_wait_gate_exclusive` 1000/1000 Violation; `poison_wait_flip` 1000/1000 Violation |
| 07e | WAIT-NO-MARK-MAPLATCH | `poison_wait_map_latch` 1000/1000 Violation |
| 07f | POISON-LOST-WAKEUP broadcast before the mark (F3 before F1) | `fail_stop_order` fs_unit.rs:780; `poison_wait_load` 441/1000 Violation |
| 08 | RAISE-READ-XX001-POISONS | `raise_contexts` fs_unit.rs:233 |
| 09 | RAISE-GATED-XX001-UNMARKED | `raise_contexts` fs_unit.rs:276 |
| 10 | EVICT-WRITE-ERR-UNMARKED | `evict_error_poisons` fs_unit.rs:859 |
| 11 | GROWTH-ERR-UNMARKED | `evict_error_poisons` fs_unit.rs:881; `slot_growth` wb_unit.rs:530 |
| 12 | LATCH-NO-POSTGRANT-CHECK | `t_poison_before_unlatch_invariant` fs_race.rs:231 |
| 13a | TRY-VICTIM-NO-CHECK | `poison_checks_every_acquisition` fs_unit.rs:399 |
| 13b | PIN-RESIDENT-NO-CHECK | `poison_checks_every_acquisition` fs_unit.rs:399 |
| 13c | GATE-TRY-NO-CHECK | `poison_checks_every_acquisition` fs_unit.rs:399 |
| 13d | ALLOC-LPIDS-NO-CHECK | `poison_checks_every_acquisition` fs_unit.rs:399 |
| 13e | SLOT-ALLOC-NO-CHECK | `poison_checks_every_acquisition` fs_unit.rs:399 |
| 13f | MAPLATCH-NO-CHECK (latch_leaf_parent) | `poison_checks_every_acquisition` fs_unit.rs:399 |
| 14 | MARK-OVERWRITES | `poison_first_class_wins` fs_unit.rs:287 |
| 15 | BROADCAST-BEFORE-RELEASE | `fail_stop_order` fs_unit.rs:780 |
| 16a | BROADCAST-SKIPS-TABLE | `poison_wait_load` 1000/1000 Deadlock; `poison_wait_settled` 1000/1000 Deadlock |
| 16b | BROADCAST-SKIPS-UNHELD | `poison_wait_unpin` 1000/1000 Deadlock |
| 16c | BROADCAST-SKIPS-GATE | `poison_wait_gate_shared` 1000/1000 Deadlock; `poison_wait_gate_exclusive` 1000/1000 Deadlock; `poison_wait_flip` 1000/1000 Deadlock |
| 16d | BROADCAST-SKIPS-MAPLATCH | `poison_wait_map_latch` 1000/1000 Deadlock |
| 17 | BROADCAST-SKIPS-POISONED | `poison_mutex_waiters` 1000/1000 Deadlock |
| 18 | DROP-POISON-SILENT | `poison_mutex_waiters` 1000/1000 Deadlock |
| 19 | HOLD-NOTHING-NO-BROADCAST | `t_poison_before_unlatch_read` fs_race.rs:324; `poison_wait_gate_shared` 1000/1000 Deadlock |
| 20 | PANIC-NO-BROADCAST | `t_poison_before_unlatch_panic` fs_race.rs:256 |
| 21 | PRE-WRITE-CHECK-MISSING | `poison_stops_eviction_write` fs_race.rs:450 |
| 22 | FLIP-WAIT-NO-MARK | `poison_wait_flip` 1000/1000 Deadlock |
| 23 | OTHER-CLASS-UNMAPPED | `fail_stop_maps_other_classes` fs_unit.rs:833 |
| 24 | FLIP-EARLY-RETURN | `flip_pending_needs_own_pass` fs_race.rs:612 |
| 25 | PASS-FLIP-AS-STARVED | `flip_pending_needs_own_pass` fs_race.rs:717 |
| 26 | PASS-NO-GEN | `flip_pending_needs_own_pass` fs_race.rs:677 |
| 27a | GATE-SHARED-NO-RETEST | `gate_wait_wakeups` 1000/1000 Violation |
| 27b | GATE-EXCL-NO-RETEST | `gate_wait_wakeups` 1000/1000 Violation |
| 28a | GATEHOLD-NO-NOTIFY | `gate_wait_wakeups` 1000/1000 Deadlock |
| 28b | FLIPGUARD-NO-NOTIFY | `gate_wait_wakeups` 1000/1000 Deadlock |
| 29 | MAPLATCH-NO-RETEST | `map_latch_wakeups` 1000/1000 Violation |
| 30a | MAPLATCH-UNCOUNTED | `map_latch_wakeups` 1000/1000 Deadlock |
| 30b | MAPLATCH-NO-NOTIFY | `map_latch_wakeups` 1000/1000 Deadlock |
| 30c | MAPLATCH-NOTIFY-PAST-ONE | `map_latch_wakeups` 1000/1000 Deadlock |
| 31a | REFUSAL-ACCEPTED supersede of a free slot | `refusals_poison` fs_unit.rs:907 |
| 31b | REFUSAL-ACCEPTED release_step6(slot_count) | `refusals_poison` fs_unit.rs:913 |
| 31c | REFUSAL-ACCEPTED release_lpid(next_lpid) | `refusals_poison` fs_unit.rs:920 |
| 31d | REFUSAL-ACCEPTED release_lpid of a free LPID | `refusals_poison` fs_unit.rs:931 |

**The gate's own mutants.** These aim at the riskiest logic the card's rows leave alone. Each ran on two runs, and every harness kill is a census.

| Own | Mutant | Result |
|---|---|---|
| OWN-1 | NOTIFY-WITHOUT-MUTEX: `notify_all_under` notifies without taking the queue's mutex | Sampled kills, all `Deadlock`, both runs: `poison_wait_load` 671/1000, `_settled` 622, `_gate_exclusive` 469, `_map_latch` 415, `_gate_shared` 225. `_flip`, `_unpin` and `poison_mutex_waiters` 0/1000, because their controllers take the queue's mutex after the park report. The mutex in `notify_all_under` is load-bearing (SF-B8). |
| OWN-2 | AFTER-CHECK-AFTER-CELL: the shared latch's after-check moved after the cell's borrow | `t_poison_before_unlatch_panic` caught (`fs_race.rs:292`: "R answered Poisoned(\"sync layer cell\") … where Stopped(InternalError) was expected"); `_invariant` survives, since no panic poisons the cell there. |
| OWN-3 | BROADCAST-FIRST-CELL-ONLY: the broadcast's walk of the node list stops after index 0 | **Survives** the six fast binaries, `fs_harness` (all 0/1000), `wb_harness` and `wb_race`. Finding: the walk past the root's cell has no test (A-3c-B-F2). |
| OWN-4 | DROP-BROADCAST-BEFORE-MARK: `lock_table_or_stop` broadcasts, then raises | Survives `poison_mutex_waiters` 0/1000. Equivalent: by §9.2's mutex clause every thread that next takes the poisoned table mutex marks first, and every woken waiter re-takes it. |
| OWN-5 | PRE-WRITE-CHECK-EARLY: E4's check before `alloc`, not after `EvictWrite` | `poison_stops_eviction_write` caught (`fs_race.rs:450`: a write came after the pause). |
| OWN-6 | LATCH-WITH-NO-RECHECK: after `on_queued`, `latch_with` waits before it re-checks `may_grant` | Caught by `buf_latch`: `harness_cell_handoff`, `t_root_latch_fair_reader_stream` and `_writer` fail, both runs. |
| OWN-7 | GRANT-SHARED-NO-UNDO: `grant_shared`'s after-check keeps the shared count | Survives every binary. Equivalent: after the mark, every gate acquisition is refused at its entry check, and no report shows the count. |
| OWN-8 | LOAD-WAIT-STOP-NO-LOWER: the load wait's exit on the mark keeps its count | **Survives** every binary. The leak is visible only through `frame_info` or `stats` on a stopped store, and no test reads it there (A-3c-B-F2). |
| OWN-9 / OWN-10 / OWN-11 | An exclusive gate waiter, an A7 waiter, or a map-latch waiter leaving on the mark keeps its registration | OWN-10 caught: `poison_wait_unpin` 1000/1000, both runs, by its `stats()` check after the join. OWN-9 and OWN-11 survive (0/1000 on `poison_wait_gate_exclusive`, `_flip`, `_map_latch` and `map_latch_wakeups`). They are equivalent: every later acquisition is refused at its entry check, and no report shows those counts (NIT on `poison_wait_gate_exclusive`'s claim). |

**Ruling (e)'s mutants** (A-3a-F2 and A-3a-F2-F1-F1, written by this gate at the tip) against the restructured `buf_race::create_freed_poison`, two runs each, are all caught at `buf_race.rs:1296`; the no-edit control passes. The records: FREED-STAYS-CLAIMED and GIVEBACK-AFTER-PIN-DROP read `freed: false`; UNPINNED-BEFORE-LOWER reads `pins: 2`; UNPINNED-UNDER-MUTEX reads `Err("Unpinned fired holding the table mutex")`.

**Probes (ruling (d)), each a complete search:**

| Build | `pin_drop` | `failed_load` |
|---|---|---|
| Base | 95,737 | 4,637 |
| Tip | 120,493 | 132,520 |
| Probe Z: the tip with the mark as a non-scheduling std atomic, two runs | 95,737 | 4,637 |

**The systematic sweep: 558 mutants.** The card's seven categories were generated over every line the card added under `src/` (`tools/gen_sweep.py` writes one span edit per site; `sweep_index.tsv` gives each id's file, line and original text). The categories not generated were written by hand from the same lists (`tools/spec_sweep2.py`).

| Category | Mutants |
|---|---|
| (1) `raise` dropped | 293 |
| (1) `check()` dropped, before and after | 59 |
| (1) a mark term dropped from a wait predicate (with `after_nothing`'s read) | 9 |
| (2) `Context` swapped | 25 |
| (3) `broadcast()`, its `notify_all_under`s and the Drops' broadcasts dropped | 18 |
| (4) a `raise` moved after the next release | 15 |
| (5) F1–F4 orders not in rows 1, 7 and 15 | 2 |
| (6) every `sqlstate()` arm to every other class, and `Stopped(c)` to each class | 78 |
| (7) each `thread_panicking()` test answering `false` | 9 |
| `poison.rs`'s internals: codes, predicates, encoding, `from_mark`, `mark`, `check`, `raise` | 42 |
| `fault.rs` | 4 |
| `latch_with` (with OWN-6) | 2 |
| `notify_all_under` (with OWN-1) | 2 |

Each mutant ran on its own fresh extract and target, debug, twice, through three passes:
1. **Fast:** `fs_unit`, `fs_race`, `buf_pin`, `buf_model`, `buf_evict`, `wb_unit`, and `fs_harness` where the category is a wait's.
2. **Phase B:** the survivors whose site the harness places were run on the `fs_harness` tests that place it, under the census.
3. **Phase C:** the remaining `raise` survivors were run on `buf_race` and `buf_latch::frame_latch_pinned`, the tests ORCHESTRATOR AMENDMENT 1 restructured.

- **Caught deterministically on both runs: 210.**
  - Fast pass, by first catching binary: `fs_unit` 149, `buf_pin` 19, `wb_unit` 18, `fs_race` 7, `fs_harness` 5 (each 1000 of 1000), `buf_model` 1. This includes all 78 `sqlstate()` arms (`sqlstate_table`) and 41 of 42 `poison.rs` mutants.
  - SW-W006 (the shared gate wait without its mark): `poison_wait_gate_shared` 1000/1000 (its 525/1000 on `poison_wait_flip` is a second, sampled observation).
  - Phase B, nine more, each 1000 of 1000 on both runs: SW-B002 (`lock_table_or_stop`'s broadcast; `poison_mutex_waiters`, `Deadlock`), B005, B006, B007, B008, B016, B017 and B018 (each notify of the broadcast and of `notify_all_under`; their wait tests, `Deadlock`), and SW-C025 (`grant_exclusive`'s after-check; `t_poison_wakeup_race_flip`: "S1 succeeded, where Stopped(DataCorrupted) was expected").
  - Phase C: one more, SW-R011 (`latch_info`'s raise), by `frame_latch_pinned`'s class assertion on both runs. The three mutants this gate's generator first built with a stray trailing comma (SW-R158, R207, R225) were rebuilt; they survive every binary and are counters only an engine bug overflows.
- **Sampled only:** SW-N2 (`notify_all_under` notifies before it locks), like OWN-1: 218–655 of 1000 on five wait tests, both runs, share met. A form failing every execution would need a pause at a park report, which OP-B11 rules out.
- **Caught by a repeatable hang:** SW-L1 (`latch_with` calls no `on_queued`) hangs `_invariant` and `_panic`, 600 s on both runs. Their controllers wait, by design, for R's `LatchQueued` report or R's end, and with the seam gone R neither reports nor ends. It removes the test's own seam, not store behaviour, so the card's trap for store mutants does not apply.
- **Not constructible:** SW-M06 (force_pins' raise moved after `drop(t)`) is refused by the borrow checker (`t`'s meta is still borrowed).

**Every survivor is equivalent or a finding**, by group:

- **Equivalent on every correct path: checks only an engine bug can fail.** These are:
  - the page table's chain, metadata, counts and states (`bad_state`, `lookup`, `meta`, `remove`, `release`, `lower`, `insert`, `reserve_free`, `clock_frame`, the §4.1 pin helpers);
  - the map's structure (`inner`, `slot`, `span`, `push`, `set_root`, `make_inner`, the map latch's body and waiter count);
  - the slot and LPID allocators' internals (bitmap bounds, `plan`, `commit`, `fresh_start`, `adopt`);
  - header ids of keys valid by construction, a frame id outside the pool for a `Pin`'s own frame, a latch queue full at its thread capacity, a waiting acquisition answering `None`, F7's busy cell, `Pin::drop`'s count already 0 and `FrameReservation::drop`'s failed release;
  - E3's header checks of the engine's own sealed page, and `mark_written`'s freed and kind refusals (see the NIT on untested refusals).
- **Equivalent by construction: a poisoned table mutex or frame cell.**
  - The table mutex can only be poisoned by a panic under a `TableGuard`, whose `MarkOnDrop` marks before the mutex is released. A frame cell can only be poisoned by a panic under its latch, whose guard marks first.
  - So every later raise at a table-lock site is a no-op (FS-ONE-MARK), and the latch's after-check answers before any cell is touched.
  - Under `TablePoison`, the first taker (`lock_table_or_stop`, or a waiter's re-take) marks.
  - The gate's, cells', node list's, slot allocator's, free-set's and write counter's mutexes are never held across code that can panic, so their `Poisoned` raises are unreachable, and so are the broadcasts on a poisoned gate's paths (SW-B010, B011).
- **Equivalent: double raises.** The callee has already raised: `writeback()` behind `slots()`/`cmap()`, a latch's errors in `Pin::request`, the map pin's errors behind P5, `grow_map`'s raises inside `BodyCell::with`, and the XX000-only helpers (`raise_own`, `BodyCell::raise`, `CurrentMap::raise`, `SlotAlloc::own`). Raising once more marks nothing new.
- **Equivalent: a before-check whose own call checks again before it acts.** The after-check refuses and gives back what it took: `try_reserve_with`, `create`, `try_victim`, `pin_latched_victim`, `gate_shared`, `Pin::request`, `latch_leaf_parent`'s walk, the slot and LPID calls whose mutex-held check follows, and the wrappers in `wb.rs`, `evict.rs` and `cmap.rs` whose inner calls check.
- **Equivalent in effect: after-checks that narrow a race window**:
  - `raise_count` and its call sites, `stop_frame`, `stop_if_marked`, P4's and C4's checks before publishing, `grant_shared`'s, `take_then`'s fast path, `alloc`'s and `alloc_lpids`' after-pins;
  - phase B: C010, C011, C012, C024, C029, C031, C032, C033 and C042 survive their harness tests.

  What slips through such a window is a count, a frame, a gate hold or a body. No page byte is read except under a latch whose own checks refuse it, and no write starts without E4's or the growth's check. Only the latch's after-check (row 12), the pre-write checks (row 21, OWN-5) and `grant_exclusive`'s (SW-C025) are placed by a test (NIT).
- **Equivalent: contexts on XX000-only or unreachable sites** (SW-X001, X005–X010, X012, X017, X020, X021, X024). SW-X011, X018 and X019 change only a failed allocation's 53200, and no test can make `try_reserve` fail.
- **Equivalent: raise-after-release moves on windows no other thread can use**: SW-M01–M05, M07–M09, M11–M15. These are a Loading frame's latch, a mutex guarding nothing the error changed, or an unreachable error; phase B confirms M09 and M13 on their harness tests. SW-M10 (the eviction seam raising after its latch's release) could only be caught by a sampled race and is pinned by reading. The spec's form of the mutant, POISON-AFTER-UNLATCH, is judged deterministically at `fail_stop` (row 1).
- **Equivalent: notifies made redundant by the mark in every predicate.**
  - SW-B012 and B013: the exit on the mark's `notify_all`, phase B.
  - SW-N4: `notify_all_under` releases, then notifies; all eight wait tests 0/1000, which is F5's own argument.
  - OWN-4.
- **Equivalent: registrations left behind after the mark** (OWN-7, OWN-9, OWN-11). Every later acquisition is refused at its entry check, and no report shows those counts. A7's `unpin_waiters`, which `stats` shows, is pinned (OWN-10, caught).
- **Equivalent at this card's uses: test-seam semantics.**
  - SW-FA1–FA3: the fault's one-shot, key and point.
  - SW-T003 and T009: hooks while panicking.
  - SW-L2: `on_queued` under the latch's mutex; no test pauses there.
  - SW-P35: `mark`'s return value for a class that never marks.
- **Survived the wait-term group, equivalent: the first read of the load and settled waits** (SW-W002, W004). Each waiter's entry check and count after-check precede it. A mark made later is followed either by the broadcast or by the loader's own `end_load`, whose notify the waiter's after-wake read answers, and every loader ends on the mark.
- **Findings, for A-3c-B-F2 (tests the card did not require; the code is right by reading):**
  - **OWN-3:** the broadcast's walk of the node list past index 0.
  - **The per-guard panic protocol:** SW-T001, T002, T004–T008, B001, B014 and B015. Each guard's mark or broadcast is masked by another's in the two panic variants; for instance, E's `GateHold` drops before its victim latch and marks first. Rows 3 and 20 judge the protocol only as a whole.
  - **A gated `PoolStarved`:** SW-X014 and R224.
  - **A gated pin's physical failures at P7, the short read and P8's read error:** SW-R019, R022 and R021. Only P9's case is in `raise_contexts`.
  - **OWN-8:** the load wait's count undo.

**Other suites (card A-3c-B, For the gate: "a kill of theirs whose share falls below the one its verdict recorded is a finding").**
- The fresh gate passed every binary of the crate. The mark adds scheduling points, so A-3b's, A-3b-0's and A-3c's harness tests now run on new schedules.
- This gate re-ran their harness kills on the tip, each on a fresh extract under the census. A-3c's were run with its gate's own edits where their anchors still occur once; rows 3, 4 and 12, SW-G15, C01 and C21 were re-anchored on the lines A-3c-B wraps. A-3b's were written from its sentences.
- Each was run once: a fixed-seed census is deterministic, and the card rows' two extracts gave identical counts throughout.
- The no-edit control passed every execution of the seven A-3c harness tests involved.

No share fell:

| Kill | Result |
|---|---|
| A-3c rows 3, 11a, 11b, 12, 17, 19 and 37, and its OWN-2 | 1000/1000 each. Row 37 is 999 `Violation` and 1 `StepLimit`, exactly as A-3c's verdict recorded. |
| A-3c rows 4 and 5 | `row_i_pool_bound_e4`, exhaustive: violation at execution 0. |
| A-3c sweep kills SW-A05, G06, G10, G15, L20, W06, P01, P02, P03, P11, P12, P14, C01 and C21 | 1000/1000 each. |
| A-3c sweep kills SW-P08 and P10 | `dirty_pin_end_wakes_waiter`, 300/300. |
| A-3b row 12 (LOAD-NO-NOTIFY) | `harness_load_waiter_woken`, deadlock at PCT execution 1, the index A-3b recorded. |
| A-3b row 13 | Exhaustive, execution 0. |
| A-3b rows 14 and 15 | `harness_unheld_pin_drop`, exhaustive, execution 26,937. |
| A-3b row 16 | `_reservation_drop`, execution 42. |
| A-3b row 17 | `_failed_load`, execution 27. |
| A-3b row 5 (FRAME-CAPACITY-ONE) | `frame_latch_pinned` (its assertion). |

## Follow-ups

- **A-3c-B-F1 (spec; rides on QUEUE row SSTORE-NEXT, which already batches E-1, SF-B5, SF-B8 and SF-B9).** The next S-STORE card carries these:
  - **E-1's flip-waiter sentence for §15 I-FAIL-STOP, with ruling (a)'s two refinements.**
    - The poisoner is a client read's pin of a resident page other than `L`, failing with an engine invariant violation through a hook, as in the read variant, while T2, held at *missed*, still holds the gate shared.
    - T1 returns XX000 before T2 is released.
    - Then T2's operation ends with the error, S1 returns it without flipping (whenever it is woken), and `epoch()` is unchanged.
    - FLIP-WAITER-UNWOKEN then fails the spec's form in every execution, as it fails `poison_wait_flip` here.
  - **SF-B8's sentence for "The interleaving harness":** "A report that a thread sleeps in a wait is made under that wait's mutex, immediately before the wait."
  - **SF-B9's sentence:** "No test panics under the harness; a test there that needs a mutex a panic poisoned uses a backend that reports the poison as the platform's mutex would."
  - **SF-B5:** the restart outcome's class is XX000 if it ever reaches a caller, and `raise` marks nothing for it.
  - **§9.2 item 3:** say whether a not-checked diagnostic's wait (here `take_unchecked`, behind `leaf_parent_id`) may leave the mark out of its predicate. Its holder never waits while it holds the latch (§5.3), so the wait always ends.
  - Until this lands, FLIP-WAITER-UNWOKEN counts as judged at A-3c by `poison_wait_flip`, under the orchestrator's routing.
- **A-3c-B-F2 (tests; for the next card that edits `tests/fs_harness.rs`, `fs_race.rs` or `fs_unit.rs`, A-3c-C or A-4c at the latest).** The sweep shows rules of this card's code that are right by reading but that no test pins. Each item is one small case. None changes engine behaviour; item 2 may need a seam in `poison.rs` that only the `test-hooks` feature builds:
  1. **The broadcast's walk past index 0** (OWN-3 survives every binary). Park a map-latch waiter on a MapInner whose index in the node list is at least 1, after a growth gives the map two levels, then poison. OWN-3 (BROADCAST-FIRST-CELL-ONLY) must then fail it in every execution (`Deadlock`).
  2. **The panic protocol per guard** (SW-T001, T002, T004–T008, B001, B014, B015). Today only rows 3 and 20 judge it, as a whole. Give the harness a panic-free form, in the spirit of `TablePoison` (SF-B9): for example, a test-only switch that makes `poison::thread_panicking()` answer true on the current task while a guard drops. Then judge, one guard at a time, that a latch guard, a `Pin`, a `FrameReservation`, a `GateHold` and a `FlipGuard` each mark before their release and broadcast after it, with a waiter parked on the queue that guard's release alone would leave asleep (a load waiter behind a loader's latch, for instance).
  3. **The context rule at the sites `raise_contexts` does not reach:** a gated pin whose load fails at P7, at the short read or with P8's read error (58030, which needs a read-fault switch in `WbFile`) must mark the store; a client read must not. A gated reservation that ends in `PoolStarved` must mark 53200 (SW-X014, R224).
  4. **The load wait's undo on the mark** (OWN-8). After `poison_wait_load`'s joins, `frame_info` of `L`'s old frame shows no count left by W.

## NITs

- NIT: `Pool::load`'s P8 short read and its P9 verification failure drop the frame's exclusive latch before they `raise` (`pool.rs`, the `n < self.page_len` branch and `if let Err(e) = checked`). Work 4 gives P8's order as "detect, raise, drop the latch, cleanup, return". No thread can observe the difference: the frame is `Loading`, its latch admits only a `try_victim`, and `try_victim` drops a latch on any frame that is not `Resident` without reading it. The next card that touches `load` should swap the two lines in each branch.
- NIT: `entry_of_inner` (`wb.rs`) computes `map_ref`, drops the MapLeaf's latch and pin, and only then raises the error, while its comment says "Raised while the MapLeaf's latch is held". `map_ref` cannot fail there (the entry index is below the fanout and the page is whole), so this is unobservable. Raise before the drops, as `current_ref_with` does, or fix the comment.
- NIT: `latch_leaf_parent`'s doc says the `LeafParent` it returns "is checked once more and given back on a mark". The only check after the take is `take_then`'s own.
- NIT: `BodyCell::take_unchecked`, the map-latch take of the not-checked diagnostic `leaf_parent_id`, waits with no mark in its predicate. That is acceptable for a test diagnostic, which §9.2 item 2 exempts, because a map latch's holder never waits while it holds it (§5.3), so the body always comes back. But §9.2 item 3 says "every blocking wait". Either add the mark term, or have SSTORE-NEXT say that a not-checked diagnostic's wait may omit it.
- NIT: `poison_wait_gate_exclusive`'s check that `gate_try_shared()` is `Stopped` "(not blocked by a stale registration)" cannot see a stale registration. On a stopped store `gate_try_shared` answers at its entry check before it reads the gate's state, and OWN-9, which keeps the registration, passes the test. That undo cannot be observed after the mark; the card's wording overstates the check.
- NIT: `poison_checks_every_acquisition`'s doc says every entry point "checks the mark before and after". A mark made before the calls can only show the first check. The after-checks are placed only for the frame latch (row 12), E4's and the growth's pre-write checks (row 21, OWN-5) and `grant_exclusive` (SW-C025). The others narrow windows no test places a mark in (the sweep's after-check group).
- NIT: refusals of impossible inputs that no test drives, each a poisoning XX000. Examples are `mark_written` of a freed page or of bytes whose kind the key does not admit (SW-R076, R080), and `lpid_stats` or `lpid_is_free` on a pool built with `Pool::new` (SW-R276, R277). `refusals_poison` took four of A-3c's; these remain.
- NIT: `pin_page` and `entry_of` check the mark again in each nested inner function. This is harmless, but every check is a scheduling point under the harness, and it adds to the searches' growth.
- NIT (card text, for the orchestrator; the gate edits no card):
  - Row 2's parenthetical should read "`raise` marks nothing for an XX000, in any context" (ruling (b)).
  - Row 7's broadcast half is a sampled kill under §15, not "in every execution" (ruling (c)).
  - Work 15.1's `fail_stop_order` says the latch's release is "seen by `try_latch_exclusive`". On a marked store a latch request is refused at its entry check, so the test reads the latch through `latch_info`, a report the mark does not refuse. That is a correct adaptation the card text should take.
- NIT: run time over Limit 9 (ruling (f)). Also `buf_latch`'s capped `harness_unheld_failed_load` grew from 7 s to about 200 s alone under load.
- NIT: `ModelPauser` has no `Arrived(name)`, so `hold_here`'s names reach the controller as `Done(name)`. The worker's mapping is documented in `fs_harness.rs`'s module doc. A distinct event kind would read better.
