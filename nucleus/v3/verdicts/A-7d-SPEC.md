Card: A-7d-SPEC
Class: spec
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 Code review sub-agent, third gate (Opus 5.6, claude-code session 9f384425-df5e-434d-bb2e-427396d6b7b4), launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the text and is neither of the earlier gates
Date: 2026-12-25
Gate-exit: NONE (not run: the review found defects first; see "Not run")
Commit: 79a38223dfd83b260beb944fccb83b285b9c5d9a
Mutants: n/a (words only; seven of I-CREATE-WHOLE's eleven were run in this gate's model and each fails there, the rest are judged by reading; none was run in code)
Followups: A-7d-SPEC-F7, A-7d-SPEC-F8, A-7d-SPEC-F9

## Verdict in brief

The design holds. For one page file in a directory, and files that nobody removes, this gate's own model found no path that loses or hides an acked commit, and no interrupted creation that blocks the next. Two sentences of §2.3 are still too wide, and followed to the letter each lets an acked commit be hidden: the creation lock belongs to one page file's name while the directory's sync belongs to all of them (R1), and the owner may remove leftovers while an open still holds one (R2). Both are mended by a few words, tested in the model. No step of the protocol changes. A re-gate can be limited to these words and F7's.

F1, F2 and F6 are closed. F3, F4 and F5 are closed by construction: no creation reads, uses or replaces what another left. The second gate's R1 to R4 are closed.

## Rework

**R1. The creation lock is per name, the sync is per directory (§2.3 "The creation lock").** The text says "nobody else syncs the store's directory meanwhile". That is false once two page files share a directory, and nothing forbids it: `wal-<id>` now lets two stores lie side by side, where the one `wal/` did not. The state, from the model (`C1,C2 fail=1,cut=1`):
1. Creation A of `db1` renames its file to `db1`.
2. Creation B of `db2`, under `db2.lock`, syncs the directory in its step 2, and that sync fails. The device never gets A's rename.
3. A's own sync succeeds and writes nothing for it (E-DURABLE). A returns, and a commit is acked.
4. The power is cut. `db1` is gone. With the failed sync earlier, A's WAL directory is gone and the commit with it.

This is CREATE-NO-LOCK's fault by another way. It cannot happen in today's code: `ckpt.rs` has one constant page file name, `pages`. The text speaks of "the page file's name" throughout and gives no such limit, so a later card that lets a caller choose the name would build it.

Words: for "is an exclusive lock on an empty file, the page file's name with `.lock` after it, which whoever wants the lock makes if it is missing and nobody removes." write "is an exclusive lock on an empty file, `creation.lock` in the store's directory, which whoever wants the lock makes if it is missing and nobody removes while a creation or an open runs there. It is one for the directory, whatever the page file's name, since a failed sync of the directory loses the entries of every store in it. No page file may have that name." Add the mutant **CREATE-LOCK-BY-NAME** (the creation lock's file carries the page file's name) to I-CREATE-WHOLE and §15.1, and to `t_create_cut`'s *Two at once*: "The same with a second creation whose page file has another name (CREATE-LOCK-BY-NAME)." The first sentence of the changelog's entry and the card's `NAME.lock` follow.

**R2. The owner may remove a leftover that an open still holds (§2.3 "What an open does without the name").** §14 step 1 says that the first rename "moves no other file", because a file that has lost its name finds its unfinished name taken. That needs the leftover to be there, and §2.3 lets the owner remove it "while nobody holds the creation lock". From the model (`C1,C1,O1,O1 rmleft=1`):
1. Open P holds the handle of a cut creation's file X and has not yet locked it. Open Q makes X's name again and dies between its two renames.
2. A new creation makes `NAME`, returns, and a commit is acked.
3. P locks X, finds meta 0 and zeros. The owner removes the leftover X. P takes the creation lock and renames `NAME`, now the new store, to X's unfinished name.
4. P dies there. The acked commit lies under a name of which the text says that it "never held an acked commit" and may be removed.

It needs two crashes and a removal in narrow windows, but every party has done what the text allows. Words: for "While nobody holds the creation lock, its owner may remove it and the WAL directory with its `id`; the store never does." write "While no creation and no open runs in that directory, its owner may remove it and the WAL directory with its `id`; the store never does. An open may hold such a file before it has any lock, and §14 step 1 rests on the unfinished name being taken." The `NotFound` detail should say the same.

## What was attacked, and how

`m3.py` in `~/.cache/nv3-review/gate-A-7d-SPEC-3/` is this gate's own model, written apart from the author's. It interleaves creations, read-write and read-only opens call by call. Opening a file and locking it are two steps. It has kills, failed syncs, a commit whose sync failed, power cuts, meta 1 unreadable, two page file names, a removed lock file, removed leftovers, a rename that looks and then moves, and a rename that needs the file closed. The syncs inside `wal-<id>` are one step; the author's model has them. It is a model of the text, not store code. Every run was complete, in at most 27 s.

| Rules | Processes; faults | Result |
|---|---|---|
| the text | 2 creations, 2 opens; 1 failed sync, 1 cut | no fault, 82674 states |
| the text | 2 creations, 2 opens; meta 1 unreadable, 1 cut | no fault |
| the text | 2 creations, 3 opens; meta 1 unreadable | no fault, 248078 states |
| the text | 1 creation, 2 opens; 2 failed syncs, 1 cut, meta 1 unreadable | no fault |
| the text, any subset of directory changes | 1 creation, 1 open, 1 read-only open; all three faults | no fault |
| the text | creations of two names; 1 failed sync, 1 cut | **R1** |
| the text | 2 creations, 2 opens; a leftover removed, and a cut or meta 1 unreadable | **R2** |
| the text | 2 creations; the lock file removed while held | commits lost, but the text forbids the removal |
| R1's words | two names, 1 or 2 opens; a failed sync, a cut, meta 1 unreadable, one or two at a time | no fault, up to 387262 states |
| R1's and R2's words | 2 creations, 2 opens; removals while nothing runs | no fault |
| R1's words, file closed over each rename (F7) | 2 creations, 1 open, 1 read-only open; 1 creation, 2 opens, 1 read-only open; two names, 1 open; each with two of the three faults | no fault |
| NAME-NOT-REMADE, NAME-ONLY-SYNCED, NAME-REMADE-USED, NAME-REMADE-BEFORE-FENCE, NAME-REMADE-UNLOCKED, CREATE-NO-LOCK, CREATE-NO-BOOT; and R1's CREATE-LOCK-BY-NAME, which is the text | as each test needs | each loses or hides a commit, or CREATE-NO-BOOT a returned store's name |

By reading:
- **The two renames.** The condition is right. Meta 0 is newest only if no meta above 0 can be read, and meta 2 is not written over meta 0 before meta 1 is synced. The first commit writes into segment 0, which stays until meta 2 is synced. A commit whose sync failed shows bytes, so nothing is renamed; if a power cut takes them, it was not acked. A missing or short segment 0 is not "whole" and goes on to step 3's XX001. A second open or a reader between the renames gets `NotFound`, or 55006 from the page file's lock, and writes nothing.
- **A moved store** keeps its `id` and finds its WAL directory. An old lock file left behind holds nothing. **A copy** is F8.
- **The WAL directory's name.** §2 defines `wal/` once, and every other place in S-STORE uses it in that sense. C-T0, C-T6-rehost and R-1-memory do not name it. In merged code the constant `WAL_DIR` stands behind `segment_path`, `list_segments`, `create_wal`, `ensure_segment` and the recycling. Card A-7d-B owns them. Its list leaves out the callers of `segment_path` and `ensure_segment` in `wal/walk.rs` and `wal/writer.rs`, the call in `ckpt.rs` (A-7c-A) and the store's tests, which all need the `id`. SimEnv is row A-1-SIMDIR. A-7d-A names no file.
- **The rest of rework 2.** R3's words, F6's and those on the read-only open's detail are in place and agree with §14.2.
- **The rulings** on leftovers, on SimEnv's own card, and on rollback and salvage after an untold refusal, a conflicting re-insert included: no state found that speaks against them, but for R2's words on when a leftover may go.
- **Mutants.** Each of the 20 new ones can be caught by its named test, CREATE-DIR-UNSYNCED and CREATE-TAKES-OVER only after A-1-SIMDIR, as the card says.
- **Contradictions.** Only C-T0 §2.5, "The creating session's id is 0", which the card names.

## Checks run

- blocks.py (`b683cec3…`) on the Base's two files gives the committed files byte for byte (S-STORE `5602e1fb…`, R-1-memory `e3b2483d…`).
- The 10 Acceptance lines other than gate.sh: rc=0 each, on a fresh `--no-local` clone of the tip.
- §15 against §15.1: 206 rows (203), 431 mutants (412; 20 new, 1 gone), 24 judged only on Phase B cards, 53 invariants (51), 69 named tests (67), no mutant without a judge. The author's numbers agree.

## Not run

fresh-gate.sh, by vm-gate or here: it was asked for only if nothing needs a rework. No mutant and no test was run in code, and the author's model was read, not run again: UNMEASURED. What a browser does with a rename of an open file was not measured.

## Follow-ups

**A-7d-SPEC-F7** (FIX-NOW; it can go into the rework). FIX-NOW: the text allows no form for an `Env` that cannot rename an open file, and §14.1's "keeps that handle until the last use of the file" forbids one. The closed form is safe in the model, so neither the format nor the protocol need change later. Words for *Backends*, in place of its last sentence: "Whether the browser's storage can rename an open file is to be measured before the browser backend ships. An `Env` that cannot may use another form in step 5 and in §14 step 1, holding the creation lock throughout: once all it wrote is synced, the creation or open closes the file, which gives the file's lock back, renames it (in §14 step 1 there and back), opens it again under the page file's name and takes its exclusive lock, all before it syncs the store's directory or writes anything else. If that lock is held it fails with 55006, and if the file there has another identity, with 58030. Nothing can be committed in the gap: the file has meta 0 and a segment 0 of zeros, so another read-write open writes no more than its fence before it needs the creation lock." In §14.1, after "nor a poisoned store while a thread of it may still write": "; §2.3's form for an `Env` that cannot rename an open file is the one exception, before anything is committed".

**A-7d-SPEC-F8** (PRE-RELEASE). PRE-RELEASE: copies and moves by the owner. (a) A copy of the page file made in the same directory has the same `creation_uuid`, so both use one `wal-<id>`, each under its own lock: an open of the copy truncates and recycles the original's WAL, and acked commits of the original can be lost. §2 forbids such a copy in one clause, with no reason and no check. Say why, put it in the user's documentation, and decide whether an open can detect it. (b) I-OPEN-TRUST's "had its name and its WAL directory synced" is not true of a copied or moved store, whose new names and bytes no store synced. Say that the owner syncs them before the first open.

**A-7d-SPEC-F9** (PRE-RELEASE). PRE-RELEASE: C-T0 §2.1's temp files are "deleted at open". Where two stores share a directory, one store's open would delete the other's. The first card that makes a temp file gives its name the store's `id`, and an open deletes only its own.

NIT: §14 step 1's look at segment 0 should say that it ends at the first byte that is not zero, so that a read error behind a record does not refuse a store that shows it was used.
NIT: §2.3's *Residual* has a second way in: image 1 fails at open, the fall-back retires meta 1, and two crashes follow. That store is empty too.
NIT: §14 step 2, "So does a `dir_root` … that the map does not map": "So does" follows "The open refuses", and should be "It refuses in the same way".
NIT: §2.3 draws another `creation_uuid` if `wal-<id>` exists, but page 0 has the first one by then: say that the creation begins again with a new file.
NIT: §14.2 has no row for a first open that fails on the creation lock, a rename or the look at segment 0.
