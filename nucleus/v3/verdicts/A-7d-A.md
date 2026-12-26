Card: A-7d-A
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: claude-code session 9f384425-df5e-434d-bb2e-427396d6b7b4 (T3 Code review sub-agent, Opus 5.6) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor any commit of the branch; it also gated A-7d-SPEC, the text this card follows
Date: 2026-12-25
Gate-exit: GATE EXIT=0
Commit: 2d229f995fb7298ec3d8f5f4c30da84dcff817d5
Mutants: on a test machine, `open_image`; the unmutated control passes. All 40 of the card's: caught. The gate's own 12: 7 caught by `open_image` (G-COUNT-UNMASKED, G-FREE-ALL, G-MAP-ENV-AS-DAMAGE, G-CHILD-REFS-UNLOOKED, G-IMAGE-ROOT-LEVEL, G-CHILD-POSITION, G-GCW-T); G-FREE-NOT-MASKED and G-LEN-ENV-DROPPED UNCAUGHT by the card's tests, caught by the gate's (A-7d-A-F1); G-OOM-AS-UNREAD UNCAUGHT (needs a failing allocation; NIT); G-SHORT-MAP-READ and G-USED-COUNT survive and are equivalent by reading (section 4)
Followups: A-7d-A-F1

## Verdict in brief
`Pool::open_image` does what S-STORE §14 step 2 and §2.2 say as merged with A-7d-SPEC (3beb02cb). I found no damaged image that it accepts, no sound one that it refuses, and no slot of the previous image left unprotected. Nothing in the code needs a change. One follow-up, tests only. Judged: 75f38279..2d229f99, 10 files, all in Touch only. Every run counted here was on a test machine and ended with vm-rc=0, and so did the official check (vm-gate, base 75f38279) in its third run; section 5 has all three.

## 1. Random damage against a plain checker
The checker is the gate's own: it reads page headers, refs and both bitmaps from the bytes, with its own CRC32C, one bit at a time, and calls nothing of the store's readers. The damage, on 14 real images (runs of 1 to 5 checkpoints, two grown ones with a map three levels high, one longer previous image, crash states): bits flipped, pages swapped, copied, torn and zeroed; files cut and lengthened; slots and the length unreadable; refs, bodies and headers of map and FreeSet pages changed with every checksum above them made right again; counts, roots and `map_level` of either meta replaced, up to 2^64 - 1.
- 319,441 cases (seeds 1 and 2), 0 wrong. 112,820 were refused with XX001, 11,939 with 58030; 17,173 opened without a previous image, 131,530 with it read, 45,979 with it unread.
- In each: opened or refused as the checker says; 58030 only where a read failed, XX001 only where there is damage, never another class; the same for the previous image's answer; every slot's use (free, pending, used, fixed, reserved, past the end), the file's length, the free LPIDs, the map's root and each MapLeaf's home as the checker has them.
- No write, sync, length change or lock: the file under test panics on any. After a refusal nothing holds the file.
- The most memory an open took was 296,092 bytes, whatever the counts said.

## 2. The previous image's slots
23,572 further runs lived on after the open, with changes, evictions and two checkpoints, the previous image sound or damaged: its free set was read in 7,239 and unread in 16,333. 0 wrong. The bytes of every slot of both images were compared at each point of a checkpoint: the previous image's stay until the first meta after the open is synced, the opened one's until the second.
By reading, `split` masks each bitmap by its own length and the result by the count; the free-set reader has already refused a free bit on a fixed or reserved slot, so neither answer holds one.

## 3. Page sizes
The card's tests use 4 KiB and fanout 4. The gate's run at 4, 8, 16, 32 and 64 KiB with their real fanouts (254 to 4,094), seven opens each with checkpoints between: every slot and entry right; a damaged map root or free-set root refused, a file one byte short refused, a damaged previous free set reported. At these fanouts `leaf_cover` refuses a level before a position without an id could come up (at most 254^7 < 2^56), so a damaged `map_level` is XX001 and not XX000; by arithmetic, and by the damage runs at fanout 4.

## 4. Mutants that survived
- **G-FREE-NOT-MASKED**: with a previous image shorter than the opened one, which is ordinary growth, the slots past its end that no image names become pending instead of free. That loses space until the first step 6, no data. No test of the card opens such a pair with a free slot past the end. The tip is right (258 slots, then 514).
- **G-LEN-ENV-DROPPED**: the length is read once more for the unread bound. If that read alone fails and the error is dropped, the bound is 0 and the previous image is protected by nothing. The tip answers 58030. No test of the card fails that call.
- G-OOM-AS-UNREAD: an allocation that fails in the previous free set's read; no test can make one here. NIT.
- G-SHORT-MAP-READ: equivalent. A file shorter than `slot_count` is refused before, and a ref past `slot_count` too. G-USED-COUNT: equivalent, since the map phase grows the bitmap to the file's length before it uses it.

## 5. Acceptance
On the tip: `open_image` 11 passed; clippy with -D warnings clean; the whole crate 70 binaries, 744 passed, 0 failed, run by `partest`, and the 2 doc tests; the wasm32 build; the scope line, on a fresh clone. No `unsafe`, `unwrap()`, `expect(`, `panic!` or numeric `as` in the added source lines.
The official check, `vm-gate` on the full hashes of tip and base, was started three times:
1. test machine 2: GATE EXIT=1, vm-rc=1 after about a minute. The machine's disk was full ("No space left on device") while it still built; no test ran. The orchestrator allowed another run after the script was mended;
2. test machine 1: the connection was lost after about a minute, before any step reported; exit 97, no result, so repeated by the standing rule;
3. GATE EXIT=0, every STEP EXIT=0, enforcement-tests SKIPPED (no scripts/ or tools/ change), vm-rc=0.

## 6. Notes
- NIT: when image `k` is sound, the previous free set is damaged and the length read for the bound fails, `NotOpened` calls that 58030 image `k`'s failure. A-7d-F has no previous image to fall back to in that case, so the open fails with 58030 either way, and a later one may succeed.
- What the MapLeafs name is not looked at, as §14 step 2 rules; amcheck's (A-8).

## Not measured
The pool under `Directory::open` (A-7d-E); a real file (`RealEnv`); more than one thread in the opened pool; an allocation that fails; random damage at page sizes above 4 KiB or at the real fanout; the tip merged with scratch/pass277 or later; timings.

## Follow-ups
**A-7d-A-F1**: PRE-RELEASE (tests only). Two tests in `tests/open_image.rs`: (a) a previous image shorter than the opened one, with slots past its end that neither names: they are free (mutant G-FREE-NOT-MASKED: drop `& below(w, was.len())` in `split`); (b) with a damaged previous free set, only the length read for the unread bound fails: the open fails with 58030 (mutant G-LEN-ENV-DROPPED: `file.len().unwrap_or(0)`). Both are written: `gate_shorter_previous` and `gate_len_once` in `~/.cache/nv3-review/gate-A-7d-A/keep/gate_sizes.rs`.
