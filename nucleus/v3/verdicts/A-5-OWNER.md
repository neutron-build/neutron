Card: A-5-OWNER
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: claude-code session abb07f09-5b64-40d4-b465-93a7d25f0503 (T3 Code review sub-agent, Opus 5.6) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor any commit of the branch
Date: 2026-12-26
Gate-exit: GATE EXIT=0
Commit: 573080450f2a044f548856873bfb69e9ee1e2446
Mutants: on a test machine at opt-level 1, controls green before and after. The card's 20: all caught by the card's tests. The gate's own 17: 16 caught by the card's tests; G-SUM-DIFFERING-ONLY by none of them, only by the gate's (F1)
Followups: A-5-OWNER-F1

## Verdict in brief
The bytes are what S-STORE §6.7 and §7.3 say, and no damage passes in silence but what §6.7 lists. The gap I described in A-7b-D is closed as far as S-OMEGA-7 meant to close it. I found no defect in the code. One follow-up, PRE-RELEASE, is a missing test. For openness: the owner field was my proposal in A-7b-D; the `value_check` was not.

## 1. The bytes
My own encoder, written from the text, with its own CRC32C: at 4, 8, 16, 32 and 64 KiB pages, tags 4, 5 and 8, eight lengths about each edge up to 1 MiB. 3,564 page readings, half of them after the page went to the file and came back: every byte from 24 to the page's end is equal, the zeros past the payload too, and so is every entry value. The value of tag 8 is 42 bytes (S-OMEGA-7-F1 stands: the text says 41).

## 2. Damage
44,316 runs: 1,243 damages for each of the three tags, each under read, amcheck, compare, delete, replace and drop, in frames and read back from the file (a wrong kind or id only in frames). They set `next`, `owner` and the reference's first LPID to every LPID of the store and past it; `index`, `used`, `value_check` and the reference's length and check to every value others have and to extremes; copy whole bodies of other chain pages; and use references of chains freed and their LPIDs taken again, of another version of the key and of another tree. My model of §6.7 foretold each outcome: the pages freed, one by one, the class of the error, and the mark or none. 0 wrong.

What a read passed although it was wrong:
- 72 readings: a chain of the same bytes, §6.7's (1);
- 102: a whole reference copied, (2);
- 1,008: payload bytes changed under a right page checksum (S-OMEGA-7-F2); amcheck and a compare find them.

Nothing else. **The old 72 cases:** the 54 by a `next` now all end in XX001 before the foreign page is touched. The 18 by the entry's reference do too, unless the other chain holds the same bytes. A `next` into a leaked page needs a store with leaked pages, which mine has not; the card's `every_field_is_judged_as_the_model_says` has them.

My first run of this test was partly empty: its damages to the reference missed the live cell. I saw it because (1) and (2) never appeared. Every damage is now proved to have landed, and the numbers above are of the second run.

## 3. The build, the patch, failures and replay
- **Every call fails in turn** at the least pool of 34 frames: a drop's walk (77 calls), builds (12), replaces (40), compares of cold chains (67). Each gave 58030 and stopped the store. From each, three crash states: both images whole, and new sessions went on. 0 wrong.
- **By reading:** the check is computed in `Stored::of`, which `entry_checks` alone calls; no other path places a chain's cell with a check of its own, and splits and packs copy cells whole (ruling 3). `leaf_patch_tail` writes all 20 bytes at once, under the leaf's latch, after the build. A build that fails stops the store before that latch goes, so nobody meets a reference with first LPID 0. `free` checks a page before `free::page` changes anything, its epoch copy included.
- **Replay** over an image that holds a part of a value: the card's test, read and run. A hole gives XX001, neither "identical" nor "different". In my runs through the real `open` 71,375 operations were replayed.

## 4. The compare
- 200 pairs of values with one length and one CRC32C, made by solving for the bits, differing at page edges, in the first and the last page, and in values whose pages are all alike: always "a different value", never "identical" and never a complaint about the sum.
- A change of the tag or of a byte of the provisional header is "different" too.
- **The CRC is outside the gate.** 4 MiB in memory: an insert takes 10.5 ms and holds the gate 2.6 ms; a compare takes 9.2 ms and holds it 1.5 ms (medians of three).
- How long a delete or a drop holds the gate is close to last time's: 0.39 and 0.31 ms for 1 MiB resident, 2.8 and 3.1 ms cold.

## 5. Whole histories
All with long values of tags 4, 5 and 8, equal bytes under several keys common.

| run | amount | wrong |
|---|---|---|
| random lives, crashes, sessions going on | 3,382 sessions, 11,851 cuts, 258,925 chains, 23,120 drops, 64,431 compares | 0 |
| failing calls of six such lives | 1,673 failures, 16,416 cuts | 0 |
| real threads with the checkpointer | 500 runs, 2,393 cuts | 0 |
| interleavings (PCT), warm and cold | 3,000 each; 647 and 1,117 images among the chains | 0 |
| lives through the real `open`, with replay | 500 stores, 5,000 opens, 129,616 commits | 0 |
| every fourth call of an open | 4 stores, 4,632 opens | 0 |

## 6. The old tests
None is weaker. `chain_compare_stops_at_a_difference` now asks for 0 chain pages read and for the words "holds a different value", which is §6.7's new rule; it is the only test that catches ALIKE-CHECK-SKIPPED. `judge.rs` and `open_support` compare both new fields of each page with the reference, and `judge.rs` now follows tags 5 and 8 as well. The rest is 4,056 to 4,044 and the entry's length.

## Not measured
- A real disk: every time above has the file in memory.
- The race of §5.3 at the latch, which §6.7 leaves open.
- Values above 4 MiB in a compare.

## Follow-ups
- **A-5-OWNER-F1** PRE-RELEASE: no test compares two values of one CRC32C whose pages are alike. `chain::same` must sum every page after the first that differs, also one that equals the caller's bytes at that place. The code does; G-SUM-DIFFERING-ONLY, which leaves such pages out, passes every test of the card. Its harm would be a wrong error text, "have the CRC32C …" for "a different value", both XX001. Add to `colliding()` a value of equal pages, for example zeros over three pages, with the difference in each page in turn.
