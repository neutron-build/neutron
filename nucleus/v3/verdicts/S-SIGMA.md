Card: S-SIGMA
Class: spec
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 review sub-agent dispatched from T3 thread 45584af2-e651-490e-862c-3402320cffa3, the independent P gate for spec card S-SIGMA. This agent wrote neither the card, its blocks script, the prototypes it cites nor the application (d9af9f8d), and is not the orchestrator.
Date: 2026-12-23
Gate-exit: GATE EXIT=0
Commit: d9af9f8d53f469a7790bc734b487dedb42818c9c
Mutants: spec card, adds no mutant. Judged by reading the rules of 7.29 against the A-5-B, A-5-C and A-6c drafts and the merged code; no mutant was run: OWN-GATE -> excluded by "It takes no gate of its own" (t_chain_build_shape) | CURRENT-MAP-DROPPED -> excluded by "except that of the chain page it has yet to make" (chain_waits_for_a_frame) | MAPLEAF-EXISTS-BY-REF and MAPLEAF-CREATE-UNCONDITIONAL in the in-place form -> excluded by "under it the page table before the ref" | DELETE-FREE-UNDER-P -> passes on a full leaf, fails on the second leaf, as Edits 22 and 24 say | IDENTICAL-UNDER-P -> excluded by "holding only the leaf" | ACK-OVER-HOLE -> admitted by one sentence of 12.4 as written (R1) | SYNC-TO-THE-POSITION, TWO-SYNCS -> excluded by "One sync at a time"
Followups: S-SIGMA-F1, S-SIGMA-F2, S-SIGMA-F3, S-SIGMA-F4, S-SIGMA-F5, S-SIGMA-F6

## Verdict in brief
**REWORK**, for three sentences: two in §12.4 (R1, R2) and one in §6.7 "Format" (R3). Each has its replacement text below. Everything else holds. D1, the MapLeaf made in place, survived every attack I made; the delete's coupling matches the merged code; the comparison and the order of a replace are sound. The three texts change no design, and the cards' drafts already do what they say.

## Rework
**R1, §12.4 "One sync at a time": a false sentence about a hole.** "It covers every commit written by then" is false when batch 2 is written and batch 1 is not. Batch 2's commit is written, but `written_end` stands below batch 1, so the sync does not cover it. That is exactly ACK-OVER-HOLE's case, and the bullet directly above says that more than one batch may be in flight. Replace "It covers every commit written by then, and a commit written while it runs waits for the next one." by:

> So it covers every commit whose record ends at or below that `written_end`. A commit above it, because its bytes were written while the sync ran or lie past a batch that is still unwritten, waits for a later sync.

In the Changelog, "one sync runs at a time and covers what was written when it started;" becomes "one sync runs at a time and covers the written prefix as it was when it started;".

**R2, §12.4 "The stop": a rule no writer can keep, and which contradicts §9.2.** "No reservation, write, sync or ack starts after the stop" is not achievable for the first three. A thread looks for the stop and then writes, and the stop can fall between the two. §9.2 item 5 allows that on purpose ("a write whose thread checked the mark before it was made may complete ... no write starts once its thread has seen the mark"). A reservation cannot look inside the append critical section either if the stop has a lock of its own, because that section is a leaf lock. Card A-6c's design does what §9.2 allows: `admit` reads the stop, then `next_ts` and `reserve` run without reading it again, and `write_ready` reads it immediately before each `write_at`. Held to the sentence, that correct writer fails. For the ack the rule can be kept and is right, since the frontier and the stop are read together. The sentence also leaves out the making of a segment, which §9.2 lists as poisoning and A-6c stops on. Replace from "A batch's write or a sync that ends" to the end of the bullet by:

> A batch's write, the making of its segment before it (§12.5) or a sync that ends in an error, or in a panic, can be finished by nobody else, and I-ACK-PREFIX's waiters cannot pass it. So it stops the writer (§9.2): from then on every wait on a frontier, and every call that would ack from one, returns the error, for a commit that a frontier already covers too, and no thread that has seen the stop reserves, writes or syncs. A thread looks for the stop before it reserves, and immediately before each write and each sync. One that looked before the stop may still finish that one step (§9.2 "How a poisoned store ends", item 5): its reservation is never written, and its write or sync acks nobody.

**R3, §6.7 "Format": two readers build two decoders.** (a) "`len` ... is at least 1" does not say what a reference with `len` 0 gives, nor one whose page count passes the `u32` index. The XX001 sentence speaks of a page only, and with `len` 0 there is no page to refuse, so a reader may answer an empty value. (b) "The bytes past `used` are zero" is stated, but the list of what is XX001 leaves it out, while §3.1 makes every malformed byte sequence XX001. One reader refuses a non-zero tail and the other serves the page. A-5's ruling 2 refuses the lengths and a first LPID of 0, and its prototype's `read` does not look at the tail; the text below follows it. Replace "`len` is the number of value bytes and is at least 1. Every page but the last is full, and the bytes past `used` are zero, so `len` alone gives the number of pages and each page's `used`." by:

> `len` is the number of value bytes: at least 1, and at most what 2^32 − 1 pages hold. A reference whose `len` is outside that, or whose first LPID is 0, is XX001. Every page but the last is full, so `len` alone gives the number of pages and each page's `used`. The bytes past `used` are written as zero, and no reader checks them.

Each quoted old text occurs exactly once in d9af9f8d's file (checked by script, `rework.py` in the evidence folder). The numstat, the diff hash and the Result hash of the card change with it, and so does S-TAU's base hash.

## Gate run
- **Extract.** The scaffold's `fresh-gate.sh` and `git-env.sh`, through the GATE-PROMPT shallow `--no-local` clone; scaffold id `f2426f789a65b7798a7f60ec70bdea971237111d`; no EXTRACT FAILED.
- **Run**, once, in a `cargo` slot (a first request waited over 50 minutes for the busy `prio` slot, was withdrawn and never started), `CPUWeight=10000`, `CARGO_BUILD_JOBS=4`, `CARGO_TARGET_DIR=~/.cache/nv3-target/gate-S-SIGMA`:
  `fresh-gate: commit d9af9f8d53f469a7790bc734b487dedb42818c9c` / `fresh-gate: base f2426f789a65b7798a7f60ec70bdea971237111d` / `fresh-gate: checks passed (5216 files hashed in 7.17 s)` / `fresh-gate: 2 file(s) matched through their eol conversion` / `STEP test EXIT=0` / `STEP clippy EXIT=0` / `STEP fmt EXIT=0` / `STEP deny EXIT=0` / `STEP wasm32 EXIT=0` / `STEP relbuild EXIT=0` / `STEP core-paths-selftest EXIT=0` / `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)` / `STEP api-surface-selftest EXIT=0` / `STEP api-surface EXIT=0` / `GATE EXIT=0`. Literal last line: `GATE EXIT=0` (shell rc 0). stderr holds one line, `sh: 0: getcwd() failed: No such file or directory`; no step failed.
- **Host smoke:** the card has none. **Interim Acceptance rule:** no line reads `cargo test`'s stdout.

## 7. Mechanics
- Base file sha256 `0101639d…742b`, tip `e79520d7…2fd4`, script `49a616ea…5b7d`: all as the card says.
- The script on a copy of the base printed `S-SIGMA: 27 edits applied`; the result is byte-identical (`cmp`) to the tip's file. All 27 Old/New pairs in the card match the script's `EDITS`.
- Acceptance lines 1 to 5, run in the clean worktree: `1`; `1`; `numstat: ok`; `diff: the edits exactly`; `scope: ok`; each rc 0. Line 6 is the fresh gate above.
- Scope: one file, `docs/S-STORE.md` (+25 −15).

## 1. D1, the MapLeaf made in place
Read against §4.1, §5.2 to §5.6 and the merged `alloc.rs` (`MapLeafStep`), `lpids.rs` (`plan`, `alloc_lpids`), `cmap.rs` (`grow_map`), `pool.rs` (`create`, the load), `evict.rs`.
- **Map latches.** Whoever holds one waits only for a later map page: `grow_map` holds one at a time and loads nothing, a load takes its MapInner's or MapLeaf's latch only to read a reference, and `create` under the MapInner's latch answers `Loading` instead of waiting. None of them can want a tree latch, a frame or the gate. So no edge leads from a map latch back to this leaf.
- **Eviction under the leaf's latch.** The new frame is obtained before any map latch. A victim that is a tree page needs its MapLeaf's latch and one that is a MapLeaf needs its MapInner's; both rank after the leaf and their holders wait on nothing outside the map. The victim is taken by `try_latch`, and the leaf is pinned and latched, so it is never the victim. A chain page's frame is already obtained in this state, so this adds no new kind of wait.
- **The flip.** The build holds the gate shared and takes none again, so it cannot queue behind the flip that waits for it. An ungated loader of the MapLeaf that meets only dirty victims ends its load before it waits for the flip (§5.4), so a build that waits for that load is not caught in a cycle.
- **Two builds and a restart.** Each looks in the page table and then at the ref under the same MapInner latch, and the maker puts its frame in the table under it. So one makes it and the others find it, being loaded or resident. Growth re-checks the root and the ref under the latch that guards them.
- **Frames.** Growth obtains none, since MapInners live outside the pool. Counting every instant of A-5-B's form (`next` taken before page `i` is made): the pinned MapLeaf of the page yet to be made, the obtained frame, and for a moment the winner's: three. In the other form, which the text allows (page `i` still held for its `next`): page `i`, its MapLeaf, the obtained frame, the winner's: four. If the winner must be loaded, the unused frame goes first. An emptied MapLeaf is dropped before another is pinned. So "within four" is true at every instant, map levels and MapInners included. With the leaf it stays within one thread's `3 × (h + 2)`, at least 9, so `n` sessions doing it at once are inside §5.4's `threads ×` term, and the last-frame wait is the one §5.3 already argues for a chain page.
- **Error or panic half way.** The mark comes before the first release (§9.2 item 1) with the leaf still latched. A made, unlinked MapLeaf or level maps no LPID and is never written after the mark.
- **Image `k`, I-LPID-EXACT.** Leaf, chain and new map pages are changed under one gate hold, so all lie on one side of the flip. Image `k` stops at the root step 0 recorded. An empty MapLeaf maps nothing.
- **Termination.** The first look fails only when no free LPID lies under the kept MapLeaf, or the chosen one is not resident. The pin then taken keeps a MapLeaf resident that has a free LPID, and the next look goes there first (`plan`'s L1). So it is two looks with nobody else allocating, and each further look needs an LPID taken by another operation. The plan made after an emptied MapLeaf names the lowest free LPID's MapLeaf, or `next_lpid`'s, as the sentence says.

## 2. The delete's coupling and G3's fixtures
The sentence is the code's rule: `Safe::Delete` drains every ancestor above the parent, keeps no parent for an inner child, and for a leaf keeps it only if `used − max_leaf_cost < U/4` (`write.rs`, `descend`). **It is the only case where P is still held.** A full leaf has `used > U − C_max ≥ 3U/4`, so one maximum cell leaves it above `U/2`, and the delete has released `P`. Hence DELETE-FREE-UNDER-P passes on the full leaf and fails on the second, as Edits 22 and 24 say. §10.4's sweep delete releases `P` always, which "at most" allows. G2 is right too: a tag-8 cell has one size (§7.3), so only a rewrite to a larger inline cell splits while it frees, and the second leaf is still unsafe for an insert, so `P` is held there and REPLACE-FREE-UNDER-P is seen in both.

## 3. The page body
24 + 8 + 4 + 4 = 40, so `page_size − 40` holds at 4096 to 65536 (65,496 fits `used u32`). `kind` and `id` come from the reference; `index`, `used` and "is `next` 0" are decided by `len`, the page size and the place. A non-null wrong `next` is found at the page it names. A cycle meets a wrong `index` at its first repeated page. `ROW_LIMIT` is 1 MiB, about 259 pages at 4096, far from `u32`. What is undecided is R3.

## 4. Comparing in place
- **Can the chain change meanwhile?** No. A chain is freed only with its entry, under that entry's leaf latched exclusively, which the comparing insert holds; a split or a pack that would move the entry needs that latch too. The page being compared is pinned, so eviction passes it over.
- **"Counts as a chain free".** I read every sentence of §5.3, §5.4 and §5.6 that names a build or a free with a compare in its place. All stay true: the waits for a load and for an unpin, the four frames, the fairness bound, the leaf-root case, reading in place with no inner latch. The one sentence it would break, that an operation which can still restart never waits for an unpin, is answered by "never restarts for them although it has mutated nothing". The insert holds the gate, so its evictions never try it.
- **Every path of §9.1.** Replay of a `Commit` and a repeated conversion: yes. The superseded ops of a chunked transaction (§9.1's exception, §14) are not settled by it: S-SIGMA-F1.

## 5. The replace and the WAL
- **Order.** Replace the entry, in the split's own mutation if it splits; release `P` once; free the old chain; build the new one. It agrees across §6.7's three sentences and A-5-C's ruling 2. The reference goes before the pages (I-LINK-ATOMIC), and reuse of the freed LPIDs is safe because `write_guard` kept image `k`'s copy and no reader without the leaf's latch can hold a chain that may be replaced (§4.2). How the new cell carries a reference that does not exist yet is left to the reader: S-SIGMA-F2.
- **One sync.** Reading `written_end` first and raising `durable_end` to exactly that is right, and at a boot it syncs what the walk accepted (I-BOOT-DURABLE). The summary sentence is wrong: R1.
- **The stop.** Refusing the ack of a covered commit breaks neither I-ACK-PREFIX, which says "only once" and so never promises an ack, nor §9.2 item 4, by which a pending COMMIT returns the error with its outcome unknown. R-1-memory's one rule here, that an appender waits on `written_end`, is a wait on a frontier and returns the error. The rest of the sentence is R2.
- **The design note** (Edit 17) is true: `commit_ts` has a fixed offset and is drawn before the section is entered.

## 6. Other sentences
I searched the whole document for the sentences these rules touch (restart, growth, in place, then freed, "loses no pack"). The remaining hits are Changelog history, §15 S3's stand-in for A-4a, and ALLOC-NEW-MAPLEAF-IN-PLACE, which is a creation under `P` and stays forbidden. `R-1-memory.md` line 177 and `C-T6-rehost.md` §4.3 stay true. Beside R1 to R3, two places are left strained and go to follow-ups: §15.1's Needs cell against its Depends rule (F5) and three fixtures that sync batch 2 before batch 1 is written (F6).

## The code cards
- **A-5-B:** nothing it rules changes. Its open points 1 to 3 are closed by 7.29, with one addition it already implements (the pin of the page yet to be made is kept). R3 adopts what card A-5 already does.
- **A-5-C:** nothing changes. Open points 1, 2 and 4 are closed; its test rows match the new fixtures. Open point 3 stays open (F1).
- **A-6c:** its design keeps R1 and R2 as rewritten here, but not R2's sentence as committed: `append_commit` may reserve after the stop.
- The line numbers and the spec hash these cards quote move.

## Follow-ups
- **S-SIGMA-F1** (card A-7d, or the spec card before it). A superseding op on a chain-bearing entry. §14 says an identical one is a no-op, and §6.7 "Comparing" releases every ancestor to find out. If the bytes differ, the op must replace the entry and may have to split, so it must descend again, and a retry that compares again never gets to replace. A-5-C's `put` over `Any` does not compare at all. Say which one replay does, and that a compare that found a difference is not repeated.
- **S-SIGMA-F2** (spec, may ride with the rework). §6.7 never says that the new cell is placed with first LPID 0 and that the build then writes the real one into it under the same leaf latch and gate hold. The order leaves no other way, but the null reference deserves its sentence, now that R3 makes a stored first LPID of 0 XX001.
- **S-SIGMA-F3** (spec). The new rules have no mutant in §15, as S-RHO-F2 found for 7.28. Register, on Phase A rows: a build that takes a gate of its own, a build that drops the kept MapLeaf, a compare under `P`, a sync that counts bytes written while it ran, an ack after the stop. A-5-B and A-6c carry the kills.
- **S-SIGMA-F4** (spec). A damaged chain that names its entry's own leaf makes a compare or a free latch a page the thread holds (§5.3 "No recursive latch"), before any check of the page's kind. A-5-B and A-5-C refuse that LPID before the latch; §6.7 should say so.
- **S-SIGMA-F5** (plan card). §15.1 says each Needs card lies in its card's Depends closure in PLAN §9. Row A-6c of the plan does not name A-4c0 (the card's own Depends does). Add it, with I-WAL-TS-ORDER, which A-6c's R1 already asks for.
- **S-SIGMA-F6** (spec or card A-7c). `t_ack_prefix`, `t_wal_chain_crash` and `t_ckpt_sync_prefix` have batch 2 "synced" while batch 1 is unwritten. Under 7.29 a sync with `written_end = durable_end` syncs no segment, so the fixtures need an earlier batch, written and not yet synced, in batch 2's segment. A-6c's `wal_frontiers_are_prefixes` is built that way.

NIT: the mutant name ALLOC-NEW-MAPLEAF-IN-PLACE now names the forbidden form with the words of the allowed one; renaming it would move rows and merged tests, so it stays.
