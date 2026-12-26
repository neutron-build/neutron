Card: S-OMEGA-7
Class: spec
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: claude-code session 9f384425-df5e-434d-bb2e-427396d6b7b4 (T3 Code review sub-agent, Opus 5.6) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor any commit of the branch, but it gated S-OMEGA-6 and wrote S-OMEGA-6-F1 to F3, which this card closes
Date: 2026-12-26
Gate-exit: GATE EXIT=0
Commit: ed22cdd81584287c287ef9c9dd50a019697ed1e9
Mutants: n/a (words only; the ten new mutants are judged by argument and, for the two fields, by a small model; none was run in the store's code)
Followups: S-OMEGA-7-F1, S-OMEGA-7-F2, S-OMEGA-7-F3

## Verdict in brief

Both rulings are right: `owner` and `value_check` in every page, the check in the reference too, and a read that compares and does not sum. The layout is complete enough to build from. One number is wrong (a tag-8 value is 42 bytes, not 41), and the list of what stays open leaves out three things. No field is missing or misplaced. Three follow-ups, all PRE-RELEASE.

## 1. Wrong pointers with both fields

I wrote a model of §6.7's checks (Python, not the store's code): eight chains of one and three pages, two pairs of them with the same bytes, a tree page, and two leaked chain ends that carry a live chain's `owner`. It makes each single change of `next`, `owner`, `index`, `used`, `value_check`, payload, and of the reference's three fields, over a chosen set of values, and copies each whole reference to each other entry. After each change it walks every entry. With both fields these are accepted:

- a `first LPID` that leads to a chain with the same bytes: §6.7's (1);
- a whole reference copied: (2). The bytes are wrong, **and a free takes the other entry's pages**, which (2) does not say;
- a changed payload byte: served by a read. §6.7 says so under "Who sums the bytes", but not in the list;
- a `next` into a leaked page that has the same `owner`, place, `used` and `value_check`. The bytes are right and no live entry loses a page, but the chain's own pages leak. Not listed.

Nothing else was accepted. Collisions (3) and the race at the latch (4) are outside the model; I agree with both by reading.

**Which field finds what.** Without `owner`, a `next` into a chain with the same bytes is accepted; without `value_check`, a reference to another chain's first page is. So each half of *Crossed* that is meant for one field is caught by that field alone. VALUE-CHECK-PAGE-ONLY accepts the crossed reference, as it should for the test to catch it.

**Freed too early, LPIDs used again.** A tree page is refused by its kind, a chain of other bytes by `value_check`, a page in another place by `index` or `owner`. Only the same bytes pass, which is (1).

**A replay over an image** meets an entry with its whole chain or neither (I-LINK-ATOMIC), so a half-built chain is never compared.

## 2. The build

Right. The check depends on the value alone and is known before the gate. The first LPID is taken before the first page is made, and each later page's before the page that names it. Restarts all lie before the first mutation, so none leaves pages behind. A build that fails half way makes the mark before it releases the leaf, so no thread and no image meets the first LPID 0.

## 3. The compare

Right, and it fits A-5-C-F2: "equal" comes from the bytes only, so an identical op is still a no-op. "Different" from the check alone is safe:

- a superseding op frees the old chain next, and the free compares both fields with the reference, so a damaged `len` or `value_check` in the reference ends in XX001 there;
- the caller that does not free is the ordinary re-insert (`btree/write.rs`, `Over::Nothing`), which answers XX001 for a different value anyway.

What passes is a whole wrong reference: the op answers "different" and frees another entry's chain. That is F2's sentence. Damage that only a read's sum would find in time is a changed payload under a good page CRC, which needs a fault in the engine or in memory. Leaving it to amcheck is a fair price, and a later read may sum without a change of the format.

VALUE-CHECK-UNCHECKED rightly has no form for the compare alone: the bytes then differ, and the sum gives XX001 all the same.

## 4. Sizes

- Payloads and page counts: right at all five page sizes (the card's own line, run).
- 150 and 162 entries per 8 KiB leaf: right (8,148 bytes at 54 and at 50 each).
- **41 bytes with tag 8: wrong.** The provisional header is 21 bytes (4 + 8 + 4 + 4 + 1; `entry::PROV_HEAD`), so the body is 41 and the entry value 42. It is still far below `V_INLINE`, so nothing that rests on it changes. F1.
- Pins: a build and a free hold one chain page at a time, so one page more changes no count. C-T6-rehost §4.3's "256 at 4 KiB, plus a few" still holds.

## 5. The drop's walk, and S-OMEGA-6-F1 to F3

§6.8's words are what `unlink` and `chained` in `btree/droptree.rs` do: the first entry with a chain, that leaf alone, one operation, and the leaf only once no entry of it names a chain. F1, F2 and F3 stand in §5.3, §6.8 and §14 step 6 in the sense I gave them. §5.3 says plainly that the new fields do not close the race at the latch.

## 6. Rows and mutants

Each of the ten can be caught by what the row says. Two points of the row are not exact (F3): OWNER-AFTER-FREE ends in XX001 and the mark like the right code, so only a look at which pages were freed tells them apart; and an image that holds the damage cannot hold the damaged entry's value.

## 7. Does anything else belong in a page now?

No, in my judgement. amcheck has what it needs. A salvage can put unreached pages together by `owner`, `index` and `next` and prove the whole by its sum; it cannot tell the key, and a key in every page would cost much for a report-only tool. A partial read cannot jump into a chain, but the row layer's 256 KiB chunks keep that walk to about 65 pages at 4 KiB. Compression belongs to the row layer, and tags 9–255 are reserved for a form the store must know. The page header still has a reserved flags byte and six zero bytes. One idea costs no byte: begin the CRC with the user key. Equal bytes under two keys would then differ, which narrows (1) to versions of one key, and amcheck could find (2) with the original gone. I do not ask for it: the check would no longer be the value's alone, a read would still miss (2), and both cases need an engine fault. If it is wanted, it must be decided before the freeze. The open format question that matters more is §5.3's S-LEVEL.

## What ran

- The card's Acceptance lines but the last, in the worktree: all pass. The author's `check.py` on both versions: OK, 216 rows, 496 mutants, 57 invariants, 76 tests.
- My model, in `~/.cache/nv3-review/gate-S-OMEGA-7/model.py`.
- The official check on `ed22cdd8` over `64215446`: GATE EXIT=0, vm-rc=0.
- UNMEASURED: the CRC timings of §6.7, which are the author's. The code that will carry the format does not exist yet.

## Follow-ups

**S-OMEGA-7-F1 (PRE-RELEASE, words).** §6.7 *Numbers*: replace "21 with tag 4 or 5 and 41 with tag 8" by "21 with tag 4 or 5 and 42 with tag 8 (its tag, 21 bytes of provisional header, and the reference)". A-5-OWNER builds 42.

**S-OMEGA-7-F2 (PRE-RELEASE, words).** §6.7 *What stays open*:
- (2): replace "a read serves the bytes under the wrong key." by "a read serves the bytes under the wrong key, and a free, that of a superseding op that finds the value different included, frees the other entry's pages."
- Before "Each of them needs an engine fault", add: "(5) A payload changed under a right page checksum: a read serves it, and amcheck finds it (above). (6) A `next` that leads to a leaked page of an earlier chain with the same first LPID and the same bytes: a read is right, and a free frees the leaked pages and leaks the chain's own, which amcheck finds as pages that nothing reaches."

**S-OMEGA-7-F3 (PRE-RELEASE, words).** §15 I-CHAIN-OWNER, *Crossed*: replace "no page of the other chain is freed, and the last image still holds every value" by "no page of the other chain is freed, which the test sees from the frees themselves and not from the error, and the last image still holds every page of every chain".
