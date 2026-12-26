Card: A-7d-SPEC
Class: spec
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 Code review sub-agent nv3-S-PSI-gate-1 (Opus 5.6, claude-code session f10c7aa4-9e81-4716-9044-7f79b4cea7cf) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the text
Date: 2026-12-25
Gate-exit: NONE (not run: the review found a defect first; see "Not run")
Commit: 974b1f2e852723225e97487d90dcbbdf24175874
Mutants: n/a (words only; the 11 new mutants are judged by argument, none was run in code by this gate)
Followups: A-7d-SPEC-F1, A-7d-SPEC-F2

## Verdict in brief

§2.3 as written lets a creation destroy a finished store that has acked commits (R1), and lets a creation empty a file whose WAL holds acked commits (R2). Both are a few words to mend. S-PSI-F3 is only half settled (R3). I found no fault in the other rulings; two follow-ups are left.

## Rework

**R1. The second look is asked of the wrong creation only (§2.3 step 0, I-CREATE-WHOLE).** "With the lock, it looks again" stands under *Starting over*. A creation that made the unfinished file itself has no such rule, and making and locking are two calls. The state:
1. A finds neither name and no `wal/`, makes `NAME.new`, and is paused before its lock.
2. C, another process, finds `NAME.new`, opens it and gets the lock. It looks again, finds no meta above 0, starts over, runs steps 1 to 5 and returns. Its store acks commits and checkpoints; then its process ends, which releases the lock.
3. A's lock succeeds. By E-HANDLE its handle is now the file named `NAME`. Nothing tells A to look, so it runs step 1 there: it writes page 0 with a new `creation_uuid` and sets the length to a new file's. Step 2 then fails, since `wal/` exists. Too late: the store is gone.

`race.py` in the gate's folder plays these steps with flock and rename on this machine's file system: page 0 is A's and the data past the new length is gone. With a second look A refuses and the store is whole. (It is a model of the text, not store code.) RESTART-UNLOCKED does not name this case, and `t_create_cut`'s "a second creation running beside the first" does not say that one is paused there. `Env::rename` refuses an existing target, so the other order (A makes its file after C has finished) harms nothing.

Words, for step 0 after "exclusive lock (§14.1 "The lock")": "; with the lock, whether it made the file or found it, look again as *Starting over* says, before the first write;". In *Starting over*, begin "With the lock" with: "This look is every creation's, since another one can lock, finish and rename a file between its making and its lock." Add mutant **CREATE-NO-SECOND-LOOK** (a creation that made the unfinished file writes without looking again) to I-CREATE-WHOLE and §15.1, and to `t_create_cut`: "A creation is paused between making the unfinished file and locking it, while a second one starts over in it, finishes, acks a commit and closes: the first refuses, and every file is byte-identical."

**R2. "No `ckpt_id` above 0" does not show that a file was never used (§2.3 "Why this is no guess").** The text says that the boot checkpoint's meta 1 is there to be found. An open can remove it. The state:
1. Step 5's directory sync fails. The process starts again with no power cut; an open finds the name, writes meta 1, and commits are acked. The process ends.
2. At the next read-write open, the reads of both copies of meta 1 fail. The open rule selects meta 0, replays the WAL, and the fence zeroes meta 1's two places, synced (§14 step 1). (A proven fall-back from image 1 does the same through the retire write, step 4a.)
3. The power is cut before this open's boot checkpoint writes its meta. The name goes back to `NAME.new`.

The file now holds meta 0 alone, and `wal/` holds every acked commit; under its right name it would recover them all. The next creation finds no meta above 0, removes `wal/` and empties the file. It takes three faults, but the paragraph exists for this very chain, and the check that closes it is cheap. A sync of the directory at the open would not close it: after a failed sync a second one proves nothing (I-OPEN-TRUST). The WAL does tell the two apart, since creation appends no record: an unfinished creation leaves in `wal/` at most segment 0, all zeros. The same check also protects a store whose page file was moved away by hand while an unfinished file lay beside it.

Words, for *Starting over* after "with 58030 (`AlreadyExists`)": "; and so does a file in `wal/` other than segment 0, or a byte of segment 0 that is not zero, since a creation appends no record and an open can have zeroed the metas above 0 (§14 steps 1 and 4a)". In "Why this is no guess", replace "so the look for a `ckpt_id` above 0 finds it" by "so the look for a `ckpt_id` above 0 finds it, or, where a later open has zeroed that meta, the look at `wal/` finds the commits' records". Say the same in I-CREATE-WHOLE's row. Add mutant **RESTART-WAL-UNREAD** and this state to `t_create_cut`.

**R3. S-PSI-F3 is not settled for the root table.** Draft 7.36 makes a map ref (§14 step 2) and the free set's counts (§4.3) integrity failures of image `k`. It still says only "refuses, with XX001" for a null or unmappable root and for a root that is a directory page, and step 4a's definition covers §3.3's checks and a decoder's refusal alone. So by the letter such an image does not fall back, though a map ref of the same kind does. Words, for §14 step 2 after "an entry's root that is one of the directory's own pages (§5.3).": "Each of these, and a directory whose pages break §6.1's order or shape, is an integrity failure of image `k` (step 4a): step 2 runs before pass 2, so every page it reads is the image's." In step 4a, after "(§3.1, §7.2, §7.3; card S-LAMBDA, S-ZETA-F1)": ", or when step 2 refuses what such pages say together: its refs, its counts, its roots".

## The rulings asked about

- **Starting over:** wrong as above (R1, R2). The lock itself, on the store's own handle and kept over the rename, is right.
- **Falling back or refusing by the reference's epoch (step 4a):** right. This open's writes carry epoch `k+1` and a reference keeps its epoch until its page is written again, so a page of image `k` whose MapLeaf was evicted and read again still counts as the image's. FALLBACK-KEEPS-EPOCH is right: meta `k+1` has meta `k−1`'s parity and would overwrite the only meta left. What the refusals leave the owner is F1.
- **The unread bound:** right. Slots past the file's end hold nothing of image `k−1`, and a page written there later has a higher epoch than any reference of that image, so I-INTEGRITY refuses it.
- **`2^32 − 2` as the last `ckpt_id`:** the arithmetic is right. The flip at `k = 2^32 − 2` closes nothing further, no build wrote a higher id, and a read-only open still serves the store. Its error class is F2.
- **`gc_w ≤ T` and `w < commit_ts`:** right; a published `W` is at most the frontier when `w` is read, and the commit's ts, a chunked one's marker included, is issued later.
- **Map refs to free slots, one compare for a superseding op, XX000 for a read-only acquisition, the poison that goes with the pool:** no fault found by reading.

## Checks run

- The card's hash is the one given. blocks.py, run on the Base's two files, gives the committed files byte for byte (S-STORE `1541a18f…`, R-1-memory `e3b2483d…`).
- The 10 Acceptance lines other than gate.sh: rc=0 each, on a fresh `--no-local` clone.
- My own checker of §15 against §15.1: 206 rows (203), 422 mutants (412; 11 new, BOOT-GCW-AS-INVARIANT gone), 24 judged only on Phase B cards, 53 invariants (51), 69 named tests (67), no mutant without a judge. The author's numbers agree.

## Not run

fresh-gate.sh, by vm-gate or here: the orchestrator asked for it only when nothing needs a rework. No mutant and no test of this text was run in code: UNMEASURED. R2 and R3 are by argument from the text.

## Follow-ups

**A-7d-SPEC-F1** (FIX-NOW; before A-7d-F builds step 4a). The refusals of step 4a's "Whose bytes" leave no way to the data. Take a leaf of image `k` with a bad entry that its first load did not show, changed and evicted by pass 2 and read again: the open calls it its own page and refuses, the same way at every open; the explicit rollback answers 55000, and §14.1 lists no salvage for it. Image `k−1` and the log may be whole. Refusing on its own is right; let the explicit rollback, and a read-only open's salvage, serve meta `k−1` for these refusals too. This can go into the rework.

**A-7d-SPEC-F2** (PRE-RELEASE). The refusal of a read-write open at `ckpt_id` `2^32 − 2` is XX000, which §9.2 keeps for engine bugs that no device content can cause; here a sound store gives it. Choose a class that fits, and give §14.2's table a row for it and for step 4a's conflict refusals.

NIT: `t_store_lock` says that a second open beside a creation "gives 55006 or succeeds"; before step 5 an open gives `NotFound` (§2.3).
