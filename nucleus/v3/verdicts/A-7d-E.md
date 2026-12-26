Card: A-7d-E
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: claude-code session abb07f09-5b64-40d4-b465-93a7d25f0503 (T3 Code review sub-agent, Opus 5.6) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor any commit of the branch
Date: 2026-12-26
Gate-exit: GATE EXIT=0
Commit: d4c48b9a9f656d0a5407ad89cb9e496071e94c0b
Mutants: on a test machine at opt-level 1 (OPEN_LIVES=60, OPEN_BASES=6), with green controls before and after. The card's 37: all caught by the test binary that the card names. The gate's own 15: 11 caught by the card's tests; G-KIND-FIXED, G-REPORT-GCW-T and G-SPLIT-COMMIT-LAST-OP only by the gate's (F1); G-PASS2-END-OFF-BY-ONE by none, and it changes no outcome (section 7)
Followups: A-7d-E-F1, A-7d-E-F2, A-7d-E-F3

## Verdict in brief
I found no history in which an open loses an acked commit, shows part of an unacked one, damages an image it may need, or loses a slot or uses one twice. Each refusal of what is not built comes before the first write. Three follow-ups, all PRE-RELEASE: gaps in the tests, two checks that come later than they could, and an error text. The tests ran on test machines, each run with vm-rc=0; the official check is vm-gate, base d5bd98eb.

## 1. Lives, opened again and again
The judge is the gate's own: its own disk, commit path, history and rules for each open. It shares with the card's tests the reader of an image's bytes, the model of the history and the comparison (`image`, `model`, `same`), which I read against S-STORE first. One to three threads commit and apply, out of order, beside a thread that checkpoints; up to nine trees of all three kinds, chains, pruning, chunks without a marker, pages of 4 and 8 KiB, the real map fanout and small ones, the pool at its minimum.
After every open: every commit acked to a client is there in full, the rest is a prefix of the history, each tree passes its check, both images on the device are whole, the free set is exact, and the boot meta's ts, `gc_w` and boot id are right. The device's two images are also read after every crash.
- **1,500 stores, 15,000 opens judged, 17,867 more cut or failed** (a dead process, a failed act that may be half done, a failed read), 16,477 power cuts, 16,390 dead processes, 6,538 of those restarts after a failed call with no power cut; 393,976 commits, 232,837 replayed: 0 wrong.
- **Every call of an open in turn, the reads too**, over 8 stores, every second call: it fails, fails half done, or is the last; then up to four ways on, and the next open is hit as well. 3,942 broken opens, 19,428 later opens judged: 0 wrong. In 1,503 of them a look failed before the first write, and none was followed by a write.
- **`create` and `open` as a product calls them**, on real files in one process, four threads: 100 opens, 17,963 commits, 15,461 replayed: 0 wrong. A second open got 55006, and a close gave the lock back.

The first long run showed 2 wrong lives and a red test of the large commit; both were my judge's. The lives had met F3's refusal, which writes nothing. The test had counted evictions made by its own reads as acts of the open. The numbers above and in section 3 are from the runs after the repair.

## 2. The fence's sync
Ruling 11 is right, and nothing is left that is reused because of a meta that was only read. In the runs above the image before the device's newest meta was whole after every crash. The device held no image before the newest only where the next meta's write had torn or covered both places of the one before, and then the newest was whole and durable. What the author had only read:
- **Boot checkpoint, steps 2 and 6, and step 5's removals, the recycled segments:** all come after the sync, and the runs cut them at every call.
- **The new store's name:** only for meta 0 with a blank segment 0, after the fence.
- **The retire write:** no path calls it yet. By reading, it goes back to a meta that was synced before the newest was written, and the fence comes first. A-7d-F must judge it by tests.

Without the sync the card's `a_newest_meta_that_was_only_read` is red. My random lives did not find it in their short form; the card's directed test is the right guard.

## 3. Replay
- **Twice over the same image:** every cut open above replays over an image that may hold part of it.
- **A commit larger than the pool:** 4,500 writes and three new trees, about 1 MiB in the log, with the least pool: thousands of evictions before the WAL is touched. 297 opens after a cut or a failure among them: 0 wrong.
- **Where it ends:** the walk's end and last record are compared with pass 1's, and nothing past the end is applied; the card's four mutants there are caught.
- **What the writer would have had:** ts, boot id, `gc_w` and root table, the kinds included, agree at each open. An existing tree in a replayed `CreateTree` is left as it is, as §6.8 says.

## 4. What is not built
400 stores ended with a chunked commit, a `DropTree`, or a `DropTree` in a chunk: 1,200 opens gave 0A000 without one acting call, and again after a power cut. A failing image and a read error, by the card's tests and section 1: XX001 or 58030, no write before the fence. No arm of `replay` drops anything silently: `Ddl` has no meaning for a tree, `RequireCkpt` was judged in step 3b, unfinished chunks are counted.

## 5. Closed
**A-7d-C-F5:** `whole()` refuses the short tail, before the fence (TAIL-CHECK-LATE caught; a tail of exactly 53 bytes opens). **A-7d-B2R-F1:** `truncate` and `replay` ask for the `Fenced` that only `begin_writes` gives. `truncate_for_tests` and `open_for_tests` exist only under `test-hooks`, which is no default and which only the crate's own dev-dependency turns on.

## 6. One thread
Inside the open there is one thread by construction: nothing is given out before the boot checkpoint. The pool, directory, writer and checkpointer that it returns were used by up to four threads in section 1. I found nothing that is right only because the card's tests have one.

## 7. Notes
- G-PASS2-END-OFF-BY-ONE lets pass 2 apply a record that starts exactly at pass 1's end. The comparison of the ends then fails the open with 58030 all the same, so no store is given out with it.
- Replay speed, from the card's figures and not from a profile: pass 1 is 0.2 s, so about 5 s for 507,000 puts is the tree insert itself, near 10 µs each, also for ascending keys. The 16 s more with a small pool are evictions and reads.
- NIT: the module text of `recover/open.rs` names COVER-AFTER-TRUNCATE and FENCE-AFTER-REPLAY, which are not among the card's mutants; the types now forbid both.
- NIT: S-STORE §14 step 1 still says that the copies "get no sync of their own"; spec card S-OMEGA-2 changes it.

## Not measured
A power cut of a real disk. A slow disk or a phone. More than four threads. Page sizes above 8 KiB. A run on wasm32. Miri and sanitizers. The older cards' mutants on this commit. A profile of the replay.

## Follow-ups
**A-7d-E-F1** PRE-RELEASE (tests). Four things that the code does right and no test of the card asks for. (a) Every tree in the tests is a `Relation`: a replay that makes each new tree a `Relation` passes them all. (b) `same` takes its floor from `Report::gc_w`, the value under test: a report that gives `T` passes. Compare it with the opened meta's. (c) No commit in them is larger than the pool: a replay that applies only the first 200 ops of a commit passes. (d) No thread runs beside another after an open. The gate's `gate_e_own.rs` (`~/.cache/nv3-review/gate-A-7d-E/own/`) has all four.

**A-7d-E-F2** PRE-RELEASE (other; needs a faulty writer). A `CreateTree` whose kind byte is none, and a write into a tree that neither the image nor an earlier record holds, are refused in pass 2, after the fence and perhaps evictions, though pass 1 reads both and neither needs a replay. Nothing is lost, and each later open refuses too. Change: judge both beside `check_built`, or have the module text name them as exceptions.

**A-7d-E-F3** PRE-RELEASE (other; `recover/header.rs`, older than this card). A power cut can leave the newest meta with one whole copy and the next meta's write torn over both places of the one before. If the read of that one copy then fails once, the open says XX001 "corrupt page: no meta is left" and names no read error, though the next open succeeds. §2.2 gives the class; the text should name the places that could not be read, so that nobody restores a backup for it. Test: `own_sole_copy` in the same file.
