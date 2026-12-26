Card: A-7d-B2R
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: claude-code session 9f384425-df5e-434d-bb2e-427396d6b7b4 (T3 Code review sub-agent, Opus 5.6) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor any commit of the branch; it also gated A-7d-B2, whose replay this is, A-7d-SPEC, A-1-SIMDIR and A-7d-B
Date: 2026-12-26
Gate-exit: GATE EXIT=0
Commit: d5bd98ebf825e17d34972431c00dcf8b6ab546f3
Mutants: run again on this tip, both controls pass: G-FENCE-ERROR-LOST, G-LAST-SHUT, G-NAME-BY-FROM, FENCE-ONE-SYNC, LOCK-RACE-LOST, 5 of 5 caught. The other 40 of the list were not run again: 34 of the card's and 6 of the gate's, all caught on 6f2bab55, whose `src/` is the same but for `recover/mod.rs`
Followups: A-7d-B2-F2, A-7d-B2-F3, A-7d-B2R-F1

## Verdict in brief
The replay changed nothing that A-7d-B2's verdict (f5d6a33d) judged, it fits A-7d-C, and A-7d-B2-F1 is closed. That verdict stands for the code. The card's sha256 begins e7a56949, as given. Judged: e79342f2..d5bd98eb, three commits, 11 files, all in Touch.

## 1. The replay
Ten of the eleven files are the same blobs at 6251f9fd as at 6f2bab55. `recover/mod.rs` is A-7d-C's text with one line for `header` in the list and one `pub mod`. The range-diff shows one more change, in `lib.rs`: the line `pub mod recover;` came with the base. The second commit is equal.

## 2. Beside A-7d-C
By reading `scan.rs` and `truncate.rs` against `header.rs`:
- **Order and syncs.** Pass 1 only reads. `truncate` says that the fence and a retire write come before it, which is what `begin_writes` and `Fenced` give. It syncs segments and `wal-<id>`, never the store's directory, so the name's sync still has no rival outside the creation lock.
- **Segment 0.** The look asks for a whole segment of zeros; pass 1 asks where the records end. A segment 0 with torn bytes and no record is not blank and the name stays: right, since an earlier open had to make the name durable before it wrote there. `truncate` keeps the opened meta's start segment, so segment 0 stays for the next look.
- **Boot id.** Only C computes it. `header.rs` has none.
- **Names.** Each file has a private `zero` for its own places. Nothing public is there twice.
- **Words only:** the card's ruling 3 says that pass 1 refuses a short segment 0. It refuses one too short for a record's header; a longer one of zeros is a clean stop. No correct build leaves either.

**Both cards' own code in one open** (the gate's `gate_open`, on SimEnv): header, pass 1, `begin_writes`, `truncate`, a commit at the writer's start. 6,000 creations, most with a failed sync; then opens with failed syncs; then up to eight lives that commit, some killed, with power cuts between. 26,064 opens, 3,038 killed, 18,758 commits acked, 4,796 last cuts: 0 wrong. No acked commit was lost, no name went after one, each boot id was above the meta's and the records'. There is no boot checkpoint and no replay in it, and no sync fails once commits begin, since only a boot checkpoint covers such a loss.

The gate's test of A-7d-B2 ran again here: 16,165 opens in chains, 646,988 cut states; 57,120 states with the newest meta on no device; 10,368 header states in both modes; 363 rounds of five processes, 174 killed. 0 wrong.

## 3. A-7d-B2-F1
Closed, each point by the mutant that survived before:
- (a) `the_fence` fails every write and sync of six fences: 58030, and no acting call after it (G-FENCE-ERROR-LOST).
- (b) `a_newest_meta_on_no_device` cuts the fence at every call, with every subset. FENCE-ONE-SYNC now falls to a crash state as well as to the exact calls. It has one such open; it asserts that there is one, that it chose meta 1, and that the device held meta 0 only.
- (c) `the_image_before_the_last` (G-LAST-SHUT).
- (d) `whose_name_is_made_again`, with a fall-back to meta 0 (G-NAME-BY-FROM).

A-7d-B-F1 closes here too: LOCK-RACE-LOST is caught by `create`.

## 4. What ran
- **vm-gate** on d5bd98eb over e79342f2, the merged batch: one run, GATE EXIT=0, every STEP EXIT=0, enforcement-tests SKIPPED (no change in scripts/ or tools/), vm-rc=0.
- Own jobs, vm-rc=0: `header` 15 passed, `create` 9; the tests and mutants above. The scope line gives "scope: ok".

## Not measured
The 40 other mutants on this tip; `gate_open` against mutants, so its power is not shown; crash states at page sizes other than 4096; a whole open with pass 2, a fall-back and a boot checkpoint (A-7d-E, A-7d-F); Miri, sanitizers, execution on wasm32.

## Follow-ups
- **A-7d-B2-F2 and A-7d-B2-F3, PRE-RELEASE,** stay open as written in A-7d-B2's verdict. F2: read errors answered with XX001, and places that could not be read are not reported. F3: the third case of §14's residual.
- **A-7d-B2R-F1, PRE-RELEASE, settle in A-7d-E.** (a) `Whole::truncate` writes, yet can be called without a `Fenced`: only a comment orders the two. Let it take `&Fenced`, or let one function of A-7d-E be the only caller. (b) `LogEnv::remove` in `tests/ckpt_support/disk.rs` panics with "a store removes no file"; since A-7d-C an open does remove segments, so the crash tests of a whole open need it there, lost and kept like the other entries.
