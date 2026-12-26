Card: A-7d-SPEC
Class: spec
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 Code review sub-agent, second gate (Opus 5.6, claude-code session 2c45feb5-d607-4693-98a6-58d1c8b6a33b), launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the text and is not the first gate
Date: 2026-12-25
Gate-exit: NONE (not run: the review found defects first; see "Not run")
Commit: 8569b3a24976d3d4bc42fbaf81245b3221d7d40d
Mutants: n/a (words only; the 16 new mutants are judged by argument, four of the creation's also in a model, where RESTART-USED-FILE and CREATE-LOOK-BY-NAME changed no result; none was run in code)
Followups: A-7d-SPEC-F3, A-7d-SPEC-F4, A-7d-SPEC-F5, A-7d-SPEC-F6

## Verdict in brief

The first gate's R1 and R2 are closed as they were stated. F1, F2 and R3 are closed but for one case of step 2 (R3 below). Two other ways remain by which a store loses acked commits or its name, both from the entries of the store's directory: a creation that starts over uses a `wal/` whose own entry may be on no device (R1), and no open makes the page file's name durable (R2). Each needs a few words, and R1 a call of `Env`.

## Rework

**R1. Starting over trusts a `wal/` that an earlier creation could not sync (§2.3 "Starting over").** "Using a `wal/` that exists" rests on a directory entry this creation did not make. The state, with one failed sync and one power cut:
1. Creation A makes `NAME.new` and `wal/`. The sync of the store's directory in step 2 fails. The device has no entry for `wal/`; the page cache shows one. A fails, and there is no power cut.
2. Creation B locks `NAME.new`. The look passes. It starts over, uses the `wal/` it sees, and makes segment 0. Its syncs of the store's directory succeed and write nothing for `wal/` (E-DURABLE: only what is "created, renamed or removed anew after the failure" is covered by a later sync; I-OPEN-TRUST says the same). Its rename is new, so step 5's sync makes the name durable. B returns, and commits are acked.
3. The power is cut. `NAME` is there, `wal/` is not, and every commit since the last checkpoint is gone.

Words, in *Starting over*, for "Creation removes segment 0 if it is there, syncs `wal/` if that exists, sets the page file's length to 0, and runs steps 1 to 5 in that file, under the lock it holds, using a `wal/` that exists.": "If `wal/` exists, creation removes segment 0 if it is there, syncs `wal/`, and removes `wal/` itself, through a call of `Env` that removes an empty directory, which card A-7d-B adds. It never uses the `wal/` it found: the sync that was to make that directory's entry durable may have failed, and a later sync proves nothing for an entry it did not see made (I-OPEN-TRUST). Then it sets the page file's length to 0 and runs steps 1 to 5 in that file, under the lock it holds." Step 2 of the sequence should begin: "make `wal/` and sync the store's directory, then". Add the mutant **RESTART-WAL-KEPT** (starting over uses the `wal/` it found) to I-CREATE-WHOLE and §15.1, and to `t_create_cut`: "A creation whose sync of the store's directory after making `wal/` fails; a second one starts over, returns and acks a commit; a power cut: the open recovers the commit."
For card A-7d-B: SimEnv keeps `wal/` as a flag that no power cut or failed sync ever loses (`sim/env.rs`, `create_dir`), so this test cannot fail there until SimEnv treats `wal/` as an entry of the root. The card's note that `create_wal` "must take the emptied one" falls away.

**R2. No open makes the page file's name durable, and a plain process crash is enough (§2.3 "Why this is no guess", §14).** The paragraph names step 5's failed sync as the one case. There is a second one with no failed sync:
1. A creation renames the file and its process dies before step 5's sync.
2. An open finds the name, runs its boot checkpoint, and acks commits. It never syncs the store's directory.
3. The power is cut and takes the rename back. The next open says `NotFound`, and creation refuses. The commits can be reached only by a person who renames the file.

A sound store is then gone from its name after a crash and a power cut. The first gate said that a sync at the open closes nothing, which is right after a *failed* sync; here none has failed, so the sync works. If power cuts can also keep directory changes independently (SimEnv's `DirLoss::Independent`), it is worse: a second creation that looked before the rename and makes its `NAME.new` after it can take the device's old `NAME.new` entry, and the page file is lost altogether.

Words, for §14 step 8, after "No transaction starts until its step 5 has made that meta durable.": "Before this checkpoint's step 4, a read-write open syncs the store's directory, since a creation can have died between its rename and its sync (§2.3 step 5); if that sync fails, the open fails with 58030." In §2.3, "One case could have been used all the same: step 5's sync fails, the process starts again" stays, with this sentence after it: "Without a failed sync the name is durable before any commit, since every read-write open syncs the store's directory (§14 step 8)." In I-OPEN-TRUST, "one whose creation failed was never a store" is not true of a file that an open has used; say "one whose creation failed may still be opened, §2.3". Add the mutant **OPEN-NAME-UNSYNCED** to I-CREATE-WHOLE and §15.1, and to `t_create_cut`: "A process crash between step 5's rename and its sync, an open, an acked commit, a power cut: the next open recovers the commit."

**R3. An unmapped page of the directory in step 2 falls between two rules (§14 steps 2 and 4a).** Step 2 lists a root that is null or "has no map position" (no place in the radix) and a directory that breaks §6.1's order or shape. A `dir_root`, or a child that a directory page names, that has a position but whose map entry is empty is in neither list. By "Whose bytes" it is "an LPID that a page names and the map does not", an untold refusal. But the explicit rollback, step 4a's "an untold refusal in pass 2" and §14.2's row all cover pass 2 only. So the ordinary open's detail names a rollback, and the rollback answers 55000. In step 2 the source is known, since nothing has been changed yet. Words: in step 2, after "one of the directory's own pages (§5.3).", add "So does a `dir_root`, or a child that a directory page names, that the map does not map."; in "Whose bytes", for "and an LPID that a page names and the map does not", write "and, in pass 2, an LPID that a page names and the map does not". Add the unmapped directory child to `t_fallback`'s FALLBACK-NOT-ON-REFS case.

**R4. No case of `t_create_cut` catches RESTART-USED-FILE (§2.3).** Since the look at `wal/` was added, every case with a meta above 0 also has an acked commit, whose record makes that look refuse, so a build that ignores the metas passes. In the model the mutant gives the same faults, state for state in number, as the text. The look at the metas alone decides when an open wrote meta 1 and no commit followed, since a boot checkpoint appends no record. Words for the test, after "a creation refuses and every file is byte-identical;": "the same with no commit after the open, so that `wal/` holds only zeros and meta 1 alone refuses (RESTART-USED-FILE empties the file);".

## What was attacked, and how

`model.py` in `~/.cache/nv3-review/gate-A-7d-SPEC-2/` enumerates every interleaving of creations and opens, call by call. It includes kills at nine of the creation's points, failed syncs of the store's directory, `wal/` and the page file, power cuts that keep a prefix or any subset of the directory changes, and an open that cannot read meta 1 and fences it. It is a model of the text, not store code. Each run below was complete, in at most 13 s.

| Rules | Creations, opens, failed syncs, power cuts | Result |
|---|---|---|
| no second look (the first gate's R1) | 2, 0, 0, 0 | acked commits lost: the model finds the old fault |
| the text | 3, 1, 0, 0 | no acked commit lost |
| the text | 3, 0, 0, 1 | no acked commit lost, no creation blocked |
| the text | 2, 0, 1, 1 | R1; and F4 |
| the text | 1, 1, 0, 1 | R2, the name gone |
| the text, any subset of directory changes | 2, 1, 0, 1 | R2, the page file lost |
| with R1, R2 and F4's words | 3, 1, 0, 1; 3, 0, 1, 1; 2, 2, 0, 2 | no fault found |
| the same, any subset | 2, 2, 0, 1; 1, 2, 2, 2 | no fault found |
| with R1, R2 and F4's words | 2, 1, 1, 1 | F3 only |

By reading:
- **The look at `wal/` (old R2) holds.** To leave no meta above 0, an open must have selected meta 0, so segment 0 was present and the acked records lie in it; or else the start segment has a higher name. Each is seen.
- **F1, the ways out:** the rollback and the salvage take image `k−1` only with every check of item 2, and only a rollback that names meta `k` retires it. I found no path that gives up image `k`'s commits without the owner's word. One sentence is missing (F6).
- **The sweep's fix and the author's table:** nothing in `wal/` or a temp file is used before the lock, and I found no contradiction with C-T0 §2.1. The table's rows are right but for "Every open's lock", whose (b) column has R2's gap, and "Emptying the page file", which leaves out the directory's entries (R1).
- **New mutants:** 15 of the 16 can be caught by their named tests. RESTART-USED-FILE cannot, as `t_create_cut` stands (R4). CREATE-LOOK-BY-NAME needs the test's own file moves, as the text says. The model does not reach it.
- **R-1-memory, C-T6-rehost, card A-7c-A:** no contradiction found beyond the changes the card already hands to A-7d-B. A-7c-A was looked at for its creation only.

## Checks run

- blocks.py (`2546bd29…`) on the Base's two files gives the committed files byte for byte (S-STORE `d6327a73…`, R-1-memory `e3b2483d…`).
- The 10 Acceptance lines other than gate.sh: rc=0 each, on a fresh `--no-local` clone of the tip.
- §15 against §15.1, with the first gate's checker on this tip: 206 rows (203), 427 mutants (412; 16 new, 1 gone), 24 judged only on Phase B cards, 53 invariants (51), 69 named tests (67), no mutant without a judge. The author's numbers agree.

## Not run

fresh-gate.sh, by vm-gate or here: it was asked for only if nothing needs a rework. No mutant and no test was run in code: UNMEASURED. R3 is by argument from the text. Whether a real file system loses a directory entry as E-DURABLE allows was not measured.

## Follow-ups

**A-7d-SPEC-F3** (FIX-NOW; it can go into the rework). FIX-NOW: with R1 and R2 mended, one path to a lost page file is left. A creation P looks and sees no `NAME`; another renames, and its step 5 sync fails, so the device still has only `NAME.new`; P then makes a new, empty `NAME.new`; an open uses `NAME` and acks commits; the open's directory sync writes P's entry over the old one; a power cut leaves the empty file as the only name. It needs a failed sync, a race between two calls and a power cut. Either find an order that closes it, or name it as a residual beside I-OPEN-TRUST's.

**A-7d-SPEC-F4** (PRE-RELEASE). PRE-RELEASE: "This never blocks the next creation" is not true after a failed sync. Step 0's directory sync fails, a second creation goes on in the `NAME.new` it sees and makes `wal/` durable, and a power cut leaves `wal/` with neither name: every later creation refuses. Nothing is lost. Words that the model bears out: where neither name exists, refuse only if `wal/` holds anything but a segment 0 of zeros.

**A-7d-SPEC-F5** (PRE-RELEASE). PRE-RELEASE: the look reads `ckpt_id` from any intact meta copy, but §2.2 fixes only a later format version's first fields, and `ckpt_id` is not one of them. An intact page 0 or meta copy with `format_version` above 1 should refuse the creation with 55000, as it refuses an open.

**A-7d-SPEC-F6** (PRE-RELEASE). PRE-RELEASE: item 2 of step 4a says that an integrity failure or a read error in image `k−1` after the retire write leaves meta `k` retired. An untold refusal there does the same and is not named, and "having written nothing more than the fence and the evictions before it" is then not true. Name it.

NIT: `t_create_cut`'s second open "before the power cut" must stop after its fence and before its boot checkpoint writes meta 1 again, or RESTART-WAL-UNREAD is not what refuses.
NIT: after an untold refusal of a page that the read-write open itself wrote, a read-only open evicts no dirty page, so it can open meta `k` whole; the detail promises meta `k−1`'s state.
