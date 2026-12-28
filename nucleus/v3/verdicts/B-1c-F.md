Card: B-1c-F
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 Code review sub-agent nv3-S-PSI-gate-1 (Opus 5.6, claude-code session f10c7aa4-9e81-4716-9044-7f79b4cea7cf) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code, but the follow-up S-2a-7-F1 that the card carries out is that of its own verdict S-2a-7, and one statement of that follow-up is corrected here
Date: 2026-12-27
Gate-exit: GATE EXIT=0
Commit: e7a0979b1237d8d46d012da50e05ec8fef488193
Mutants: none of the gate's own; the author's five are taken from their report, not run again
Followups: B-1c-F-F1, B-1c-F-F2

## Verdict in brief

The move changes nothing, and the new states are right on the file's grid. **A sentence of my own verdict S-2a-7 was wrong, and the card and the code repeat it:** the store's writer does not write a group batch with one `write_at`. It makes one for each record. So "the first commit whole, the next torn" was made before this card. What the new form adds is a record whose header is whole and whose body is cut, and a page whose beginning is new. That is worth having. B-1c-B's card must say which call its judge makes (F1).

## Gate run

fresh-gate.sh run on a test machine by vm-gate, base given by hash. `fresh-gate: commit e7a0979b1237d8d46d012da50e05ec8fef488193`, `fresh-gate: base 4d182f423e1e5cd7753edd27dad900064515ddae`, `fresh-gate: checks passed (5578 files hashed in 1.62 s)`, `fresh-gate: 2 file(s) matched through their eol conversion`, `run-tests: 188 of 188 ok in 443 s`. Steps test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest, api-surface: `EXIT=0`; `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)`. Last lines: `GATE EXIT=0`, `vm-rc=0`, then the machine's end line. One run.

## 1. The move

I compared the base's file with the kit's line by line. Apart from the type parameter, docs, a written-out `Default` and a private `lock`, the only change of code before the new states is how `Began` is made.

- **FLAKE-3 is all there:** `begins`, `after_failure` and its place after the failure's entry with the lock let go, and the stop read before the log's lock. The probe is cloned out under the lock, asked with nothing held, the note is made, and only then is the log taken to push it. The thread is still the caller's.
- **Both users can note `Began`:** `begins` asks `N: From<Began>`; the store's `Note` has it, and a workload that never calls `begins` needs nothing.
- The author's counts agree: three binaries to the state, `ckpt_wal` within the base's own spread, since it is concurrent.
- No new dependency, no feature, no store item re-exported.

## 2. The new states

- **Grid:** `sectors`, `part` and `head` count from the file's start; for a write from 100 to 1300, `s = 1` keeps 412 bytes. `s` is 1, half and all but the last, each once, and is never 0 or the whole.
- **`Head`** with all else kept is a state a disk may leave.
- **Stricter than a real disk, as the old choices are:** two unsynced records often share a sector. `Only`, `AllBut`, `OnlyHead` and `Random` may keep the later record's bytes in it without the earlier one's, which a page cache cannot write. Also, a lost write still lengthens the file with zeros if a part of it "stays". Such a state can only raise a false alarm, not hide a fault. A failure that needs one must be looked at with this in mind.
- **`Random` is made again** from its cut and number, which the printed `Keep` holds, for the same log. A concurrent test on real threads has another log at each run, so there the print is not enough: F1 (b).
- The mask of `These` is used up to 7 operations only; `Random` has no such limit, and 70 are tested.

## 3. What the new states judge

`ckpt_wal` and `drop_crash` use `None` and `All` only, and no store test meets more than 7 loose operations at a `subsets()`, as reported. The store's own WAL needs no follow-up: `wal_crash.rs` tears by sector on SimEnv, with batches out of order too, and `open_cut`, `create`, `ckpt` and `dir_crash` ask `choices()`. B-1c-B's judge is the right place for the rest. **In one sentence: at each cut it must judge `crash.subsets()` where more than 7 operations are loose, and `crash.choices(fresh)` elsewhere.** Its prototype calls `choices(fresh)` alone, which makes the torn records but never a random state.

## 4. `t_old_choices_stay`

It holds the whole list and its order, and the bytes of `All`, `None`, `AllBut(1)`, `Only(2)`, `AllTorn(0)` and `OnlyTorn(2)`, and of `AllTorn` for a write inside a sector. A change in any of these forms is seen. **Not seen:** what `These` keeps (only its names are compared), and what overlapping writes give. By reading, both are as they were. NIT below.

## Follow-ups

**B-1c-F-F1 (FIX-NOW, words of card B-1c-B, before GLM begins).** (a) The judge's call, as in point 3. (b) A failure prints the log's operations up to the cut (names, files, offsets, lengths) beside the `Keep`, since a run on real threads cannot be made again. (c) Among the states that must be reached: A's record whole and B's cut behind its header, both unsynced, which is `AllHead` on B's write while A's is loose. B's record must be longer than a sector; its 700-byte value does that. (d) "The crash harness" there still names the old place and says "the two files are ready in the kit".

**B-1c-F-F2 (PRE-RELEASE, comments; B-1c-B can take them).** `disk.rs`'s module docs ("a group batch is one `write_at` of several records") and the doc of `t_torn_keeps_its_beginning` say what the writer does not do: `Writer::reserve` makes a flight of its own for each record, and `write_ready` one `write_at` for each of its parts. Say instead: a record or a page of more than one sector, whose beginning is there and whose end is not. The test itself is right as a test of the disk.

NIT: `t_old_choices_stay` could compare the bytes of one `These` and of two overlapping writes.

## Not run

No sandbox job: reading left no doubt that a mutant would settle. I did not run the author's mutants or counts again, and did not time any binary.
