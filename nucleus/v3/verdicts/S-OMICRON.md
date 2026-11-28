Card: S-OMICRON
Class: spec
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-5 (max)
Gate-session: T3 review sub-agent, Claude Code session ece8ddf7-53d6-4acc-888b-454c62800e4a, dispatched from T3 thread 45584af2-e651-490e-862c-3402320cffa3 (an independent P gate for card S-OMICRON: this agent wrote neither the card nor its application 709627a7, and is not the orchestrator)
Date: 2026-11-28
Gate-exit: GATE EXIT=0
Commit: 709627a7d28075d51bf76b05de03ae82894a4a1a
Mutants: spec card, no code to mutate. The three new spec mutants, judged by reasoning on their forms as written: EPOCH-K-HOME-CURRENT -> the adoption run (S2 reads X's pre-epoch-k marker) caught | TAKEN-BEFORE-READ -> the take variant (no copy is made, so only the image ref is left) caught | SLOT-NO-RECHECK -> the take variant (the reused slot fails §3.3: XX001) caught. Gate's own planted faults on the applied doc (each committed on a throwaway branch of a fresh no-local clone; Acceptance 1-14, both locales alike): G1 Q3 partly un-applied -> 13 | G2 S3's step-2 case dropped -> 9, 10, 12, 13 | G3 C9's frame-at-k+1 exception dropped -> 13 | G4 SLOT-NO-RECHECK cut from K3 -> 10, 11, 13. Gate's own exhaustive interleaving model of C9's take (one MapLeaf; a writer, a claim, an eviction): the text as written admits two schedules that lose a MapLeaf's epoch-k content silently (D1: a claim between taking the copy and appending its record; D2: a record appended between the choice and the re-check), and no judge of the card catches either; with fixes R-1 and R-2 every terminal state is correct (11 of 11)
Followups: S-OMICRON-F1

## Verdict in brief
**REWORK**, on `709627a7d28075d51bf76b05de03ae82894a4a1a`. The mechanics are clean:
- the commit is the card's fifteen blocks applied verbatim (my own parser reproduces the tip byte for byte, and the reverse gives the base);
- scope is the one doc;
- Acceptance lines 1–14 pass in both locales;
- the fresh gate is green on its first run.

**SF-C8 is right.** Its comparison is exact in every case I could construct, the tie included, and so are SF-C10, SF-C11, SF-C12, S3's new case and the pool-floor ruling.

**SF-C9 is not yet exact, and that is the defect.** The take's re-check misses two ways a claim of the MapLeaf's own epoch copy can add the MapLeaf's epoch-`k` content to the list behind the map phase's back. In both, image `k` takes the MapLeaf from an older base (its stale current home, its image ref, or nothing), every check passes, and meta `k` is written. That is silent loss on the storage critical path, in the rule A-3c-C-C is waiting for, so it must be fixed before merge. The fix is two sentences (R-1, R-2 below) plus judges. Everything else in the card can be carried as it is.

## Gate run
- **Scaffold extract** (GATE-PROMPT step 1): the shallow `--no-local` clone of `nucleus/v3-scaffold` printed **6d1731dbad31e5b28a1ca939c7f69e09983c677c** (the card's parent), with no `EXTRACT FAILED` line.
- **Command**, run from `~/Workspace/neutron-v3`: `systemd-run --user --scope --quiet -p CPUWeight=10000 -- env PATH=$HOME/.cargo/bin:$PATH CARGO_TARGET_DIR=$HOME/.cache/nv3-target/gate-S-OMICRON bash "$fg/fresh-gate.sh" 709627a7d28075d51bf76b05de03ae82894a4a1a`. Stdout and stderr were captured separately in `~/.cache/nv3-review/gate-S-OMICRON/fg1.stdout` and `fg1.stderr`; stderr is empty and the process exit is 0.
- **Lines, verbatim:**
  - `fresh-gate: commit 709627a7d28075d51bf76b05de03ae82894a4a1a`
  - `fresh-gate: base 6d1731dbad31e5b28a1ca939c7f69e09983c677c`
  - `fresh-gate: checks passed (5083 files hashed in 1.53 s)`
  - `fresh-gate: 2 file(s) matched through their eol conversion`
  - `STEP test EXIT=0`, `STEP clippy EXIT=0`, `STEP fmt EXIT=0`, `STEP deny EXIT=0`, `STEP wasm32 EXIT=0`, `STEP core-paths-selftest EXIT=0`
  - `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)`
  - `STEP api-surface EXIT=0`
  - the literal last line: **`GATE EXIT=0`**
- **Known load rows (FAST-TRACK §3):** none failed, so no re-run was needed. `$fg` was removed afterwards.

## Mechanics
1. **Own parser.** `~/.cache/nv3-review/gate-S-OMICRON/mech/apply.py` reads the card's Edits section independently of the author's `blocks.py`:
   - 15 blocks; the stated order equals file order;
   - each Old occurs once in the untouched base (sha256 `246ecc38…5195`, 2063 lines), in file order, with no overlap, and once at its turn;
   - with `<date>` = 2026-11-28 (the commit's date), the result is sha256 `1d88e4070b6861456b7741a502f7b12e5988b5ffc840dabf443d1ab0672b27bc`, 2071 lines, equal (`cmp`) to the tip's blob;
   - the reverse, last block first and New to Old, gives the base byte for byte.
2. **Scope.** `git diff nucleus/v3-scaffold...HEAD --stat` shows one file, `nucleus/v3/docs/S-STORE.md` (17 lines added, 9 removed), which is the card's whole Touch only list.
3. **Acceptance lines 1–14**, extracted from the card and run with `/bin/sh` on a fresh `--no-local` clone of `card/v3-S-OMICRON`: **14 of 14 pass in the default locale (en_CA.UTF-8) and 14 of 14 under `LC_ALL=C`**. The checker (line 11) prints `180 rows; 303 mutants; 24 judged only on Phase B cards; 49 invariants; 58 tests` and `OK` in both. Line 15 is the gate, above.
4. **Planted faults** (see `Mutants:`). All four were caught, both locales alike.

## Correctness

### SF-C8: sound
I re-derived the defect on draft 7.25 and checked C8 case by case against the spec and the merged code. The code facts used:
- `evict.rs` E4 writes a victim's home as `Ref { slot, epoch: ce, crc }`, and `mark_written` refuses a home whose epoch is not the content epoch (fact II);
- a load publishes its frame as `Loading` (P4), then reads a MapLeaf's ref under its MapInner's latch (`current_ref_with`, P5), and sets the frame's content epoch from the ref's epoch.

The cases:
- **MapLeaf not resident.** It left the pool clean (fact IV), so its current home holds its latest content, with ref epoch equal to its content epoch.
  - Home epoch `k`: the current home is right, and its epoch is above every image ref (`≤ k−1`).
  - Home epoch `c < k`: the image ref's epoch is at least `c` (fact I), so C8 takes the image ref, which is right. In a tie the two pages carry the same entries. A page with a list-`c` record still unapplied to M would stay dirty, which keeps M resident (§4.1); a resident M is not this case.
- **Frame found at `k+1`, with no copy or record.** M's content epoch at flip `k` was below `k`, or its first `k+1` mutation would have made a copy. So the home's epoch is at most that content epoch, which is at most the image ref's: C8 takes the image ref, which is right. A home written at `k+1` is excluded.
- **The tie, strict.** `map_dirty_mapleaf_home`'s case (home and image ref both at epoch 1) must go to the image ref. A tie never favours a newer home: a home written at content epoch `c` holds content no newer than what map phase `c` took.
- **No image ref.**
  - Made in epoch `k`: a home at `k` is taken.
  - Made in `k+1`: a null home or one at `k+1`, so it is not part of image `k`, which is right.
  - Made earlier: it has an image ref (fact I), except after an abandoned image, after which nothing is built (SF-C11).
- **Old records.** An entry that the last writing map phase's records changed names a page that has stayed dirty since: its eviction or free would have mutated M. By induction over checkpoints, every dirty data page is at content epoch `k` at flip `k`: step 2 leaves each one clean, at `k+1`, or listed. So list `k` records that page again. C8b's facts (I)–(IV) are the spec's.

C8's conclusion holds only at the take. "Reaches that choice only with no frame, copy or record" (C8b) needs C9's re-check to cover what D1 and D2 show it misses (NIT-3).

### SF-C9: the frame take and the latch order are sound; the slot take misses claims (D1, D2)
**Sound.**
- A frame take is ordered before every later copy decision, §5.2 record and touch check, because each is made under that frame's latch.
- A slot take is ordered before any later load: the load publishes before it reads the ref under the same MapInner latch, and the re-check reads the page table under that latch.
- No copy exists when a frame is found at content epoch `≤ k`, and none can appear after a slot take.
- The frame-at-`k+1` exception is needed (SF-C8's own case) and safe: every later frame carries `k+1`.
- A moved home cannot come back with the same ref, since every later write carries `k+1` or above (NIT-2: say so in the text).
- A-3c-C-C's Work 6 M4 (i)–(v) matches C9 sentence by sentence, including both defects below.

**D1. A claim between taking the copy and appending its record is invisible.**
- Nothing in the spec keeps a claimed copy findable until its record is appended. §5.2 has the page-table analogue: "its map entry is updated … before its frame leaves the page table, so that a pin finds the page in its frame or through that entry" (mutant EVICT-UNLINK-BEFORE-ENTRY). §5.6 "Reserve" has nothing like it.
- Card A-3c-C-B, which is waiting to start, takes the copy out of the reserve's index at K6 ("`Taken`, unlinked from the list and the index"), before K8's write and K10's append.
- §13's "its epoch copy" lookups and C9's re-check ("the reserve holds no epoch copy of the MapLeaf") then miss it. So does the existing "append-before-release guarantees [the record] exists once its copy … has been written": the map phase never waits on the copy's latch.

*Counterexample CX-1:*
1. In epoch `k`, MapLeaf M is evicted to `h` (ref epoch `k`), reloaded, and has an entry set again by the eviction of page X. At flip `k`, M is dirty at content epoch `k`, `h` lacks X's epoch-`k` entry, and M's image ref carries `k−1`.
2. In `k+1`, a writer's first mutation of M installs M's copy C; M's frame is at `k+1`.
3. A second writer's `write_guard` claims C: K6 takes it out of the reserve, K8 writes it to `s_c`, and the claim is held at `ClaimWritten`.
4. The map phase finds no copy at (i), M's frame at `k+1` at (ii), no copy at (iii) and no record. C8 then gives `h` (epoch `k`, above `k−1`), chosen under M's MapInner latch, and the map phase reads `h`.
5. The claim appends `(Map{0,i}, s_c)`. M is not built, so the append is accepted.
6. The re-check passes: a frame was seen at `k+1`, no copy is in the reserve, and `h` has not moved. M is built from `h`, and M5 frees `s_c`.

Image `k` maps X's home from before its epoch-`k` write. S2 reads X's old marker, and no check fails. If M's frame was evicted at `k+1` before step 4, the base is the image ref, so all of M's epoch-`k` change is lost; with no image ref, M is not part of image `k` at all.

**D2. A record appended between the choice and the re-check is not re-checked.** This holds even with the copy kept findable during the claim.

*Counterexample CX-2:*
1. M is not resident at flip `k`; its home `h` holds its epoch-`k` content.
2. The map phase finds no copy at (i), no frame at (ii) and no copy at (iii).
3. A writer then loads M from `h`, first-mutates it (copy C; frame at `k+1`), and M is evicted at `k+1`: home `s2`, and `h` is freed, since no list names it. A claim takes C and has not yet appended.
4. The choice, under the MapInner latch: no frame is in the table and no record exists. The current home is at `k+1`, so C8 gives the image ref (epoch `k−1`). The choice does not look at the reserve.
5. The claim appends and releases.
6. The map phase reads the image ref. The re-check passes: no frame, no copy, and the base is not the current home. M is taken from its image-(`k−1`) page.

M's epoch-`k` change is lost, the record is ignored, and its slot leaks when M5 leaves M unwritten. Every step is one the spec allows during the map phase: a first touch of an untaken MapLeaf, an eviction at `k+1`, and a claim of a map copy.

**Model.** `~/.cache/nv3-review/gate-S-OMICRON/model/claim_window.py` (sha256 `2e047cfa…`) explores every interleaving exhaustively, for M either dirty at flip `k` with a lagging home or not resident (terminal states are ok / silent / loud):

| Claim order | No record re-check | With R-2's record re-check |
|---|---|---|
| Unlink first (A-3c-C-B K6) | silent: lag 3, nolag 2 | still silent: lag 3, nolag 2. The late append lands before `mark_built`, and A-3c-C-C refuses only on `is_built`. |
| Copy findable until the append (R-1) | lag 0; nolag 1 silent (D2) | 0 of 11 wrong |

- The alternative fix for D2 (the choice also requires no epoch copy in the reserve, a claimed one counting; `claim_window_alt.py`) is also clean with R-1.
- Limits: one MapLeaf, one writer, one claim and one eviction; it models the spec's steps, not A-3c-C-C's code.

### SF-C10, SF-C11, SF-C12 and S3: sound
- **SF-C10.** C10 bounds S1's clause by the map phase (A-3c-C-C), as its own argument always had it. The safety sentence now names the image map and A-3c-C-C: A-3c-C-B's data phase writes data pages only, and S4's MapLeaf clause comes with A-3c-C-C's Work 5. "From A-3c-C on it opens one" matches A-3c-C's Work 5, now running.
- **SF-C11.** Abandon over an empty list, refuse over a list with records, and no later image is built: this is consistent with C8's reliance on fact (I), and with A-3c-C's `open_for` and `flip_refuses_open_list`.
- **SF-C12.** Re-derived: after a fully built history a data page is never dirty below `k` at flip `k`. A MapLeaf below `k` is named through its image ref; C8 never takes the home this write makes.
- **S3.** The step-2 case is a stand-in for fixtures only.

### Consistency
- **I-FREE-SAFE and I-TWO-GEN.** C9's three slot sources are protected while they are read:
  - a record's slot by §4.4 item 2;
  - an image ref's slot by item 1 (the durable image `k−1` names it);
  - the current home by item 3, while it is current, which is why its move is re-checked.
- **I-FREE-EXACT.** Neither the step 6 schedule nor the derivation of the bitmap from the built map changes.
- **§4.4's last paragraph.** Image `k` still names no MapLeaf eviction home: a home taken by C8 has content epoch `k`, so M5 writes M to a slot of its own.
- **§5.6.** The new "taken" rule is consistent with the MapLeaf copy sentence.
- **S1 and S3.** Consistent.

## The pool-floor ruling (A-4a-E): sound
"Evict every dirty page, one S1 flip, then the variant's flip abandons the empty first image" leans only on two rules:
- SF-C11, a stand-in rule this card adds;
- §5.6's MapLeaf sentence, which copies only at content epoch `e − 1`.

Checks:
- **Nothing is mutated between the flips.** The inserts restart at their allocation, before their first mutation and their prune; loads and clean evictions are not mutations.
- **At the variant's flip,** every page is at content epoch `k − 1`. So A-3c-C-C's touch check passes every MapLeaf mutation after it (`< e − 1`), no victim is a previous-epoch one, and nothing appends.
- **The eviction step is necessary.** A dirty page evicted between the flips would list a record, and the variant's flip would then be refused.
- **Nothing lost is read.** No image is built after the abandonment, so MapLeafs at `e − 2` mutated without a copy lose nothing that is read.
- **Any base.** It works before A-3c-C (no list; S1's clause), on A-3c-C and A-3c-C-B (S1's clause; abandon), and from A-3c-C-C on (the `e − 2` touch check).
- **The judge is unchanged.** RESTART-KEEPS-EMPTY-MAPLEAF is still judged as before, through the pin tracker.

One fixture point goes to A-4a-E's author (NIT-4).

## Open points T-1 to T-7
- **T-1** (mutant names are A-3c-C-C's): agreed.
- **T-2** (C8 as "at most `k` and above the image ref's"): agreed. It equals "exactly `k`" in a store whose every image was built, and it is safer otherwise.
- **T-3** (C9's exception for a frame at `k+1`): agreed. It is required by SF-C8's own case and is A-3c-C-C's `seen_newer`.
- **T-4** (C10's third edit): agreed. Without it, the safety clause ends at A-3c-C while the rule runs to A-3c-C-C.
- **T-5** (two records for one MapLeaf in one checkpoint): agreed that no spec change is needed for the pair. Both hold the same bytes, and R-2's record clause applies only to a base that is not a record. A-3c-C-C's M5 must free **every** record slot of the key that is not M's current home, not just one.

  But "current home" must include a home that a write of M's frame has made and whose parent ref that write has not yet set (§4.1's two-step write). Otherwise M5 frees M's next current home: see S-OMICRON-F1.
- **T-6** (S3's step-2 case): agreed.
- **T-7** (the pool-floor fixture): agreed, the two-flip form (F1). It needs neither A-3c-C-C's map phase nor S3.

## Required for the re-cut (REWORK)
1. **R-1 (D1).** State that a copy a claim has taken stays its page's epoch copy until the claim has appended its record and released the copy's latch. The map phase's lookups ("its epoch copy", "checks for the epoch copy again") and C9's re-check must find it and wait on its latch, as §5.2 keeps a dirty victim in the page table until its entry is set. Then correct C9's "and no claim appends a record for it" argument, and C8b's "reaches that choice only with no frame, copy or record", to rest on it.
2. **R-2 (D2).** C9's re-check must also confirm, where the base is not a record, that the list holds no record for the MapLeaf; otherwise it discards the read and decides again. The model-equivalent alternative, used together with R-1: the choice also requires that the reserve hold no epoch copy of the MapLeaf, a claimed one counting.
3. **R-3 (judges).** Each rule needs a falsifiable form on the rows that judge the take (A-3c via A-3c-C-D, and A-7f). Suggested:
   - **CLAIM-UNLINK-BEFORE-RECORD** (a claim takes the copy out of the reserve before it appends its record). It fails a claim variant of `t_step2_waits_for_claimed_copy`: a hook holds a claim of M's copy between its write and its append while the map phase decides M's source, with M dirty at flip `k` and its current home lagging. Image `k`'s M is built from the stale home.
   - **RECHECK-IGNORES-RECORD** (the re-check does not look at the list). It fails a record run: hooks hold the map phase after (iii) while a writer loads, copies, mutates and evicts M and a claim takes the copy, then hold it after its choice until the claim appends. Image `k`'s M is its image-(`k−1`) page.
4. Update E1/E2's text, the counts and Acceptance accordingly. The other blocks may be carried unchanged.

## Follow-up
- **S-OMICRON-F1** (spec gap, pre-existing since S-MU's draft 7.21; it must close before A-3c-C-C's M5 is implemented, and the re-cut is the natural place, since the sentence sits on the §13 line this card already edits).
  - *The rule as written.* §13 step 2: "A slot the list records for a map page it rewrites leaves §4.4 item 2 once the new one is written; it is reusable only if no other reference of §4.4 holds it, since it may be the page's current home". Read literally, it frees a MapLeaf's next home in §4.1's two-step window.
  - *The window.* A §5.2 previous-epoch eviction of M, during the map phase, writes M to `s_new` and appends `(Map{0,i}, s_new)` under M's latch. It then releases the latch, and only afterwards latches the MapInner to set the ref.
  - *What goes wrong.* In between, the map phase latches M's clean frame (content epoch `k`), takes it, writes M, and finds under the MapInner's latch that `s_new` is no current ref. The ref is still the old home, so it frees `s_new` (A-3c-C-C's M5: "whose slot is not `refs[c]`"). The evictor then makes the free slot M's current home. A reuse later fails M's reload with XX001 on a sound device, and M's next eviction frees the slot again: a double free, or the home of the page that reused it.
  - *Fix.* The sentence counts as the page's current home the home that a write of its frame has made and whose parent ref that write has yet to set. A-3c-C-C's M5 must then tell that home apart. One way: the evictor marks a pending home in the list, under the frame's latch, and E6 clears it under the MapInner's latch.

## NITs
- **NIT-1.** C8: "has one that carries a lower epoch" → "has one whose epoch is lower than that home's ref's" (E1 and E2 say "above its image ref's").
- **NIT-2.** C9: "for its current home, that no write has moved that home" should say how: the ref is unchanged, field for field. A move leaves a ref epoch of `k+1` or above, so the same ref never comes back; a slot-only comparison turns a reused home into a false XX001. The card's rationale has this argument, but the text does not.
- **NIT-3.** C8b's "reaches that choice only with no frame, copy or record" holds at the take, not at the choice, and only once R-1 and R-2 are in.
- **NIT-4** (for A-4a-E's author, not the spec). F1's evictions leave the inserts' paths cold, so an insert's first restart can be a cold-page restart rather than its allocation's. The existing hook text ("At each insert's first restart … pinned its MapLeafs") should be keyed on the allocation's restart, or the fixture should reload the paths clean before the first flip. Either way, nothing is mutated.
- **NIT-5** (card text). A-4a-D's Notes give A-4a-E's S2 dependency as "A-3c-C". After the split, S2's read-back is A-3c-C-C's Work 7. The pool-floor variant itself builds no image and needs no S2.

## For the orchestrator
- **A-3c-C-B** (waiting): under R-1, K6 must leave the claimed copy findable (indexed, latched by the claim) until K10's append, or the index must find a copy that is being claimed; add a test.
- **A-3c-C-C** (blocked): M4's lookups and re-check follow R-1 and R-2, and M5 follows T-5 and F1. Its Notes' SF-C8 and SF-C9 texts are superseded by the re-cut's C8 and C9.
- **A-3c-C-D**: R-3's runs join its A-3c row.
- **A-3c-C** (running): unaffected, since its list, abandonment and refusal match C10 and C11.
- Scratch, models and records are in `~/.cache/nv3-review/gate-S-OMICRON/`: `notes.md`, `mech/`, `model/`, `fg1.*`.
