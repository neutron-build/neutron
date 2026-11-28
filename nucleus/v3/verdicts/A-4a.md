Card: A-4a
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-5 (max)
Gate-session: claude-code session 4fee19de-cfa2-40df-9176-629669261395 (T3 Code review sub-agent, the P gate of record for A-4a, tier R, effort max; requested by T3 thread 45584af2-e651-490e-862c-3402320cffa3; independent: this agent wrote neither the card (revision 2) nor any of the three GLM 5.4 runner attempts (to 0c2986f5), and is not the orchestrator)
Date: 2026-11-28
Gate-exit: GATE EXIT=0
Commit: 0c2986f5cde7ede6b5f1d73e60878a0b1f18f24b
Mutants: card rows 1-25 (row 16 as 16a-16f), each on its own fresh extract: all 25 caught at the test each names, on every run: rows 1-15 on 2-3 runs (fixed seeds); rows 17-20 20/20; rows 21-25 1000/1000, with the unmutated build passing 1000/1000. Row 16 is caught as its stated effect (16b, 16c -> prune_marks_exhaustive :396; P1 negated -> :380). Its bare form is equivalent on the domain (ruling 1; a probe shows it differs only at w = u64::MAX) | sweep 159 over entry.rs (59), prune.rs (32) and Work 1's page.rs functions (68): 132 caught. 27 survive: 14 equivalent or unreachable, 8 unpinned but safe (NIT), 5 findings (SP10, SP11, SG30, SG31, SG68 -> A-4a-F1) | own: OWN-1 PRUNE-GROUP-BY-FULL-KEY, OWN-2 COMPACT-REFUSES-LATE, OWN-4 LATCHED-RESTART-REPORTS (1000/1000), OWN-5 INNER-REBUILD-WRITES-FIRST and OWN-6 (P3 sees tag 4 only) caught; OWN-3 SEP-FROM-FIRST-LEFT UNCAUGHT (finding, A-4a-F1; a gate probe kills it) | oracle clause: without it A-2's fuzz fails 36/100 on the correct header (ORC-1); with it, mutant 6 fails A-2's fuzz 37/100 (ORC-2); the tip passes 300/300 (ORC-3)
Followups: A-4a-F1

## Verdict in brief

**MERGE-WITH-FOLLOWUPS** on `0c2986f5cde7ede6b5f1d73e60878a0b1f18f24b`.

The entry codec, the page helpers and the prune marks follow S-STORE draft 7.25: §3.1, §3.3, §6.4, §7.1–§7.3 and §10.2–§10.3.

The nine A-3c-F6 tests do what verdict 380b0b3e asked of them:
- each one kills its mutant on every run: 20 of 20 for the unit cases, 1000 of 1000 for the race cases;
- the unmutated build passes each race test 1000 of 1000 times.

All 25 of the card's mutant rows are caught at the tests they name. Row 16 is caught as its stated effect; its bare form is equivalent on the function's domain (ruling 1).

The scaffold's fresh gate passes (`GATE EXIT=0`). The card merges cleanly onto the moved scaffold (6d1731db), and the merged tree passes clippy and the seven relevant test binaries.

One change was left out of the gate's brief: commit 0c2986f5 adds a clause to A-2's `oracle_slotted`, which Limit 1's letter forbids. Ruling 0 judges the clause correct and required, and keeps it.

The one follow-up, A-4a-F1, is test-only. It pins four behaviours the card states and no binary checks today; the gate's probes show each mutant is real:
- `prune::marks` refusing an undecodable cell;
- `leaf_split_at` at its legal bounds;
- `leaf_split_at`'s separator lying above `last(left)`;
- `compact` at the boundary of A-2-F1's check.

## 1. The gate run (GATE-PROMPT step 1; FAST-TRACK §3.2)

**The extract.** The scaffold's `fresh-gate.sh` and `git-env.sh` came from a shallow `--no-local` clone of `nucleus/v3-scaffold`, with replace objects and grafts off. The scaffold id is `6d1731dbad31e5b28a1ca939c7f69e09983c677c`, the A-4c0-T merge. Neither extract failed.

**The command.** The script ran on the full tip id, at once, under `systemd-run --user --scope --quiet -p CPUWeight=10000 --`, with `CARGO_TARGET_DIR=~/.cache/nv3-target/gate-A-4a`.

**The output.** stdout, verbatim:
```
fresh-gate: commit 0c2986f5cde7ede6b5f1d73e60878a0b1f18f24b
fresh-gate: base 6d1731dbad31e5b28a1ca939c7f69e09983c677c
fresh-gate: checks passed (5084 files hashed in 1.52 s)
fresh-gate: 2 file(s) matched through their eol conversion
...
STEP test EXIT=0
STEP clippy EXIT=0
STEP fmt EXIT=0
advisories ok, bans ok, licenses ok, sources ok
STEP deny EXIT=0
STEP wasm32 EXIT=0
STEP core-paths-selftest EXIT=0
STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)
api-surface: no files in scope
STEP api-surface EXIT=0
GATE EXIT=0
```
stderr was empty and the exit status was 0.

**Load.** None of FAST-TRACK §3's known load or zombie rows could fire, because the enforcement step was skipped (the card changes nothing under `scripts/` or `tools/`). One run was enough. The extract directory was removed afterwards.

## 2. Scope (step 2)

`git diff nucleus/v3-scaffold...HEAD --stat` lists nine files, each on the Touch-only list:
- `src/lib.rs`, `src/page.rs`, `src/entry.rs`, `src/prune.rs`;
- `tests/page_format.rs`, `tests/entry_codec.rs`, `tests/prune_marks.rs`, `tests/wb_unit.rs`, `tests/wb_race.rs`.

Nothing is in a protected path. No file under `wb_support/` or `buf_support/` changes, and no `Cargo.toml` does.

The limits:
- **Limit 3:** in `lib.rs`, `pub mod entry;` sits directly above `pub mod map;`, and `pub mod prune;` directly above `pub mod store;`. The added doc bullet is Work 4's text.
- **Limit 4:** `page_format.rs` gains Work 1.6's six tests and the one `fuzz_slotted` assertion, and also the `oracle_slotted` clause ruled on below.
- **Limit 2:** `entry.rs` and `prune.rs` name no `std::sync`, `std::thread`, thread-local, `std::fs` or `std::time` item.
- **Limit 5:** across every added line of the nine files, not only the two that Acceptance line 8 greps, there is no `sleep`, `timeout`, `Instant`, `SystemTime`, `yield_now`, `Duration` or `env::var`.
- **Limit 7:** there is no `allow`, no TODO and no `unsafe`, and no `unwrap`, `expect` or `panic!` in `src`.

## 3. Rulings

### Ruling 0: the `oracle_slotted` clause (commit 0c2986f5; not in the gate's brief)

**What changed.** Commit 0c2986f5 adds `&& (kind == 4 || page[36..44] == [0; 8])` to A-2's raw-byte oracle `oracle_slotted`. Limit 1 says A-2's tests "pass with none of them edited; a failure there is an ESCALATE, not a test edit". Limit 4 says `page_format.rs` gains "exactly" Work 1.6's tests.

**What happened.**
- In attempt 2 the worker reported the failure as ESCALATE 1 and did not edit the test.
- The runner then failed Acceptance line 1 and retried with its generic text, "Fix it within the same card".
- In attempt 3 the worker applied the clause and put it first in its RESULT.

**Ruling: the clause is correct and required. It stays, and it is no REWORK cause.**
- **The card contradicts itself.** Work 1.2 makes `header` refuse a Leaf whose right-child field is not zero. That is A-2-F2, from card A-2's own body table: "right-most child LPID u64 (Inner); 0 in a Leaf". A-2's oracle had never encoded that row, because A-2's `header` did not enforce it either; that missing check is the gap A-2-F2 names.
- **A-2's test fails on a correct build without the clause.** `page_fuzz_mutated` uses `ProptestConfig { cases: 256, failure_persistence: None, .. }` with no fixed seed. Measured on fresh extracts (ORC-1): with the clause removed and `header` correct, it fails 36 of 100 runs. The shrunk input is "header gave Err(Corrupt("a Leaf's right-most child field is not 0")), the oracle Some((3, 6, 68, 2328))". Limit 1 therefore could not be met by any correct Work 1.2.
- **The clause adds exactly the table's row.** It makes the oracle accept strictly fewer pages, and the oracle stays independent of `header`. No assertion of A-2's is removed or loosened.
- **It strengthens A-2's fuzz.** With the clause kept and mutant 6 applied (the Leaf check removed, ORC-2), `page_fuzz_mutated` fails 37 of 100 runs: A-2's fuzz becomes a second, sampled judge of A-2-F2. The tip passes both of A-2's fuzz drivers 300 of 300 times (ORC-3).

FAST-TRACK §1 says "a spec wins over a card". Here the format rule wins over a limit that did not foresee the oracle.

**What is left for the orchestrator** (anomaly 3): the runner's generic retry text pushed the worker past a card's ESCALATE-not-edit line.

### Ruling 1: ESCALATE 1 (row 16, PRUNE-MARKS-PROVISIONAL)

**1. The bare form is equivalent on the function's domain.** The bare form removes only P1's skip. `marks`' domain is a leaf's cells, in key order, each of which `validate_entry` admits, with a `w` that satisfies §10.1. On that domain no test can kill the bare form:
- **A provisional entry comes first in its group.** Its suffix is `u64::MAX`, and §7.2 encodes `!u64::MAX = 0`, which sorts before every version of the key. So the loop meets it only while P2's `i` is unset.
- **There, `ts ≤ w` cannot hold.** The test is `u64::MAX ≤ w`. §10.1 gives `w ≤ W ≤ visible_ts`, and §7.1 says `u64::MAX` is never a commit timestamp, so the test is false.
- **In the other branch a provisional tag changes nothing.** Tags 6–8 are not P2's 0–3 and not P3's chain tags 4–5.

The gate measured this. On a gate probe file in its own extract, the bare form returns `[1]` for `[ProvLive@MAX, Live@15]` only at `w = u64::MAX`, where the correct answer is `[]`. It agrees at `w` ∈ {0, 1, 10, 15, 16, 1000, `u64::MAX − 1`}, and the unmutated build passes both probes.

The worker's "on every entry a tree can hold" leaves out the `w` half of the domain, which this ruling adds. `w = u64::MAX` is outside §10.1, but a caller fault can produce it; A-4a-D's row PRUNE-W-MAX passes exactly that value. P1's skip is what then keeps a provisional head from shadowing.

**2. The row's stated effect is the right judge.** The row defines its mutant by its effect: "P1 is dropped, so a provisional entry counts as the group's first version". That effect is the fault that matters. A provisional head taken as the newest `≤ w` version gets real versions marked, which is a silent loss. An equivalent edit cannot measure a test, so judging the bare edit would measure nothing.

The test kills the effect deterministically, in two independent forms:
- 16b: the provisional entry becomes `i`;
- 16c: the skip is removed and the provisional suffix counts as `≤ w`.

Both fail at `prune_marks.rs:396`, on window `0..2` of `[ProvLive@MAX, Live@15]`: marks `[1]`, oracle `[]`. P1's boolean negated (16d) fails at `:380`.

Not a defect. The row's wording should name the effect (NIT).

### Ruling 2: the nine A-3c-F6 cases

Each case was checked three ways: its text against verdict 380b0b3e's "Follow-ups" (the fix each mutant asks for), its test against Work 5, and its kill on a fresh extract. The mutants are the A-3c gate's own edits (`gate-A-3c/tools/spec_sweep.py`, `spec_sweep6.py`, `spec_own.py`). SW-C17 and OWN-3 were re-based onto A-3c-B's interfaces (`cell.with(key, &parked, true, ..)`, `self.own(self.slots())`), without changing what they do.

| Case | Test | Kill on the mutant | Unmutated |
|---|---|---|---|
| SW-L02 | `lpid_held_scripts` (i) | 20/20 at `wb_unit.rs:1336` "(i): 7 once": `Taken { lpids: [7, 7, 8], pinned: [3, 4] }` | 20/20 pass |
| SW-L07 | `lpid_held_scripts` (j) | 20/20 at `:1355`: `Restart { leaf: 3, emptied: [2] }` against `Taken([1], [])` | 20/20 pass |
| SW-B02 | `lpid_held_scripts` (k) | 20/20 at `:1373`: `Taken { lpids: [5] }` against `Restart { leaf: 2, emptied: [1] }` | 20/20 pass |
| SW-C06 | `leaf_past_cover_unmapped` | 20/20 at `:1426`: `Err(Corrupt("page id 0x0 is not the expected id 0x2"))` where `Unmapped` is right | 20/20 pass |
| SW-C12 | `growth_race_level` | 1000/1000 at `wb_race.rs:905`: root level `Some(3)` against `Some(1)` at T2's pause | 1000/1000 pass |
| SW-C17 | `growth_race_inner` | 1000/1000 at `:1010`: `inners: 7` against `6` | 1000/1000 pass |
| SW-W07 | `latched_pin_restarts_for_flip` | 1000/1000 at `:1098`: `Seen(Restarting, Lpid(1), ..)` against `Done("T")` | 1000/1000 pass |
| SW-T02 | `entry_set_waits_for_mapleaf_latch` | 1000/1000 at `:1193`: `Done("E")` against `Seen(LatchQueued, MapLeaf(0), ..)` | 1000/1000 pass |
| OWN-3 | `entry_set_before_supersede` | 1000/1000 at `:1298`: records `[Used, Free]` against `[Used]` | 1000/1000 pass |

**The races are deterministic.** Each one is ordered by a hook event: a thread is spawned or released only after the event the controller waits for. No count of runs is needed for that, but the 1000-run figures above confirm it.

**What the controller does.** It makes only table-only calls (`map_shape`, `slot_use`, `stats`, `frame_of`), and holds only the latch it is told to hold.

**Record, release, join, then assert.**
- `latched_pin_restarts_for_flip`, `entry_set_waits_for_mapleaf_latch` and the two growth races follow the rule.
- `entry_set_before_supersede` holds two `assert!(others < 16, ..)` bounds inside the scope, before the join (NIT). With its two reported events neither can trip, and the bound after `release_all` cannot leave a thread paused.

**OWN-3's kill holds both ways.** The test records `slot_use(old)` at every `LatchTaking` of the MapLeaf after `EvictWrite` and wants exactly `[Used]`. So a supersede-first edit is caught whether or not it takes an extra latch: with one, the record grows to `[Used, Free]`; without one, it is `[Free]`.

`wb_harness.rs` is untouched, because SW-T02's case is an OS-thread race, as the card says.

### Ruling 3: the codec and the prune marks against S-STORE §6 and §7 (and §3.1, §3.3, §10.2–§10.3)

**Byte layouts (§7.2, §7.3).**
- `prefix`, `entry_key`, `upper`, `seek` and `seek_newest` are the formulas' bytes:
  - `escape(k) ‖ 0x00 0x00`;
  - `‖ be64(!ts)`;
  - `‖ 0xFF × 9`;
  - `entry_key(k, s)`;
  - `entry_key(k, u64::MAX) = prefix(k) ‖ 0x00 × 8`.
- The tests compare each against oracles written from §7.2. Every sweep edit of them (SE01–SE10) is caught.
- Value bodies follow §7.3's table:
  - tags 0 and 2: any length;
  - tags 1 and 3: empty;
  - tags 4 and 5: 16 bytes (`len u64, first LPID u64`);
  - tag 6: at least 21 (`txn` = u32 boot id + u64 n, then `seq` u32, `data_seq` u32, `flags` u8);
  - tag 7: exactly 21;
  - tag 8: exactly 21 + 16 = 37;
  - tags 9–255: reserved, `Corrupt`.
- The classes match the card: tombstone {1, 3, 7}, live {0, 2, 4, 5, 6, 8}, chain {4, 5, 8}, provisional {6, 7, 8}. The doc notes that §10's "live" is the ordinary half.

**Ordering, I-ENC-ORDER.** X-2's proptest is ported with seed `0x0A4A_0001` and 256 cases. Around it are:
- the seven directed pairs at every ts pair from {1, 7, `u64::MAX − 1`};
- `upper` checked against every suffix, 0 and `u64::MAX` included;
- the newest-first order inside a group, with the provisional head first;
- §7.2's prefix ranges, over all 256 one-byte extensions.

TS-ASC and ESCAPE-OFF are caught.

**Decoding from the right.** `decode_key` is `Corrupt` for a key under 10 bytes, a wrong terminator, a lone or trailing `0x00`, or `0x00` followed by anything but `0xFF`. It is never a panic, matching §7.2's "A key that does not decode is XX001". It returns `ts` for every suffix and leaves validity to `validate_entry`, as the card says. I-TAG-RESERVED's XX001 on read paths belongs to A-4e (§15.1).

**Provisional entries and the timestamp rules (§7.1).** `validate_entry` returns `Invalid` (XX000, the write side), naming the check, for:
- a key or value that does not decode;
- the suffix 0;
- a provisional tag without `u64::MAX`, or an ordinary tag with it;
- tags 4, 5 and 8, until A-5.

The fuzz target holds `validate_entry` to an independent oracle on every input. VALIDATE-ZERO-TS and every sweep edit of `validate_entry` (SE51–SE59) are caught.

**The separator (§6.4).** `shortest_separator` returns `b`'s prefix of length `p + 1`, `p` being the common-prefix length. That is a shortest `s` with `a < s ≤ b`, the doc's proof is right, and `Invalid` unless `a < b`. `leaf_split_at` returns it for `(last(left), first(right))`.

A separator below `first(right)` keeps `inner_route` correct: keys at or above `s` go right. But `inner_route`'s comment, "separators are always the first key of the page to their right", no longer holds for `leaf_split_at`'s output (NIT, for A-4a-C).

**Identity (§3.3).**
- `reset_body` writes the kind, the flags, the reserved bytes and an empty body, and keeps `crc`, `id` and `epoch`.
- `rebuild_leaf` and `rebuild_inner`, and the right page's preparation in all four splits, use it. `init` is byte-identical to A-2's.
- The seed is unaffected: `pool::new_page` zero-fills, so its right pages still get `id` 0 and `epoch` 0.

**The prune (§10.2, §10.3).**
- **P1:** a provisional entry, by its suffix, is never marked and never `i`.
- **P2:** `i` is the group's first ordinary entry with `ts ≤ w`. Later entries with tags 0–3 are marked, and `i` itself never is.
- **P3:** `i` is also marked only when it is a tombstone (tag 1 or 3), the group ends on the leaf (`end < n`), and no later entry of the group holds a chain (tag 4 or 5).
- **P4:** tags 4, 5 and 8 are never marked.
- **P5:** `w = 0` marks nothing.

This is §10.3's "What it may do", read with §10.2's provisional rule. Two points the gate checked against the text:
- The elision of a first-on-leaf tombstone whose group continues from the left is safe. Such a tombstone is either the newest `≤ w` version, or a version shadowed by one on the left, and every older version is on this leaf and marked.
- A leaf is never emptied, because its last group's `i` is never marked.

The exhaustive oracle is written independently from P2–P4 and §10.2's read rule, over the global list and every window. All six card prune mutants are caught.

## 4. Correctness review (step 3)

**Work 0's table.** All nine rows were re-bound at 4abe2f08, row by row, under the table's names and lines (I1–I9). Each line holds the named item.

**`page.rs` against Work 1:**
- A-2-F1: `compact` refuses `cur < free_end` after placing every cell in scratch and before any page write.
- A-2-F2: `header` refuses a Leaf whose bytes 36..44 are not zero, and `leaf_cell`'s sum is checked.
- The six new pub functions have the card's signatures and error kinds; the open ones are judgment call 8.
- `leaf_split` keeps A-2's behaviour and separator.
- `inner_split` delegates to `inner_split_list` with A-2's balance, through `inner_split_point`.
- `inner_rebuild` checks the length, the order and the fit before writing, so a refusal leaves the page unchanged.
- A-2's ten tests pass, with the one clause of ruling 0.

**`entry.rs` and `prune.rs`.** They are pure byte functions. Every index is a `get`, every sum is checked, there is no truncating `as`, and every pub item has a doc citing its §.

**Runtime (Limit 6).** Every new test, timed by the gate with the host at load 12, runs well under 30 s. The longest are `prune_marks_exhaustive` at 3.07 s and `row_i_enc_order` at 2.37 s; every other new test runs in 0.4 s or less.

**Tests beyond the card's list.** The worker's judgment calls 4 and 6 put the three-key proptest and the two fuzz drivers in their own top-level functions. They run under Acceptance line 1 and the gate's run. Acceptance lines 2 and 3 name a binary and one test, so line 3 does not run `prune_marks_three_keys` (NIT).

## 5. Mutation evidence (step 4; tier R)

**Method (FAST-TRACK §3.2).**
- Every mutant got its own fresh `git archive 0c2986f5 nucleus/v3 nucleus/v2 | tar -x -m` extract.
- Each got a copy of one pristine target, with `nucleus-store`'s fingerprints, rlibs and test binaries deleted.
- Each ran only the named binaries, six mutants at a time, through `~/.cache/nv3-review/gate-A-4a/tools/mutrun.py`. Results are in `results-card.jsonl`, `results-sweep.jsonl`, `results-oracle.jsonl` and `results-probe.jsonl`.
- The gate's probe files (`tests/probe_m16.rs`, `tests/probe_a4a.rs`) existed only in the gate's own extracts.
- The worktree was never touched: `git status` stayed clean, with no stash and no rm.

**The card's 25 rows.** All are caught at the test the row names, on every run. File names are relative to `crates/nucleus-store/tests/`.

| Row | Mutant | Catching test | Runs failed | Failure |
|---|---|---|---|---|
| 1 | TS-ASC | `row_i_enc_order` | 3/3 | `entry_codec.rs:241`: the bytes `[0,…,0,1]` against the oracle's `[0,0,255,…,254]` |
| 2 | ESCAPE-OFF | `row_i_enc_order` | 3/3 | `:281` "group of []@1 must sort below [0]@1" |
| 3 | TOMBSTONE-AS-VALUE | `row_i_enc_roundtrip` | 3/3 | `:401` `ValueView { tag: Live }` against `Tombstone` |
| 4 | DECODE-PANIC | `row_i_enc_roundtrip` | 3/3 | panic at `src/entry.rs:123`, "attempt to subtract with overflow" |
| 5 | COMPACT-OVERLAP-UNGUARDED | `compact_overlapping_cells` | 2/2 | `page_format.rs:216` "three cells of 2716 bytes at 200: expected Corrupt, got Ok(())" |
| 6 | LEAF-RIGHT-CHILD-UNCHECKED | `leaf_right_child_nonzero` | 2/2 | `:216` "4096 bytes, bit 0: Leaf, header: expected Corrupt", with `right_child: PageId(1)` |
| 7 | SEP-NOT-SHORTEST | `shortest_separator_cases` | 2/2 | `:1654`, for `[97]` and `[97,98,99]`: `[97,98,99]` against `[97,98]` |
| 8 | REBUILD-RESETS-IDENTITY | `split_keeps_identity` | 2/2 | `:1267` "leaf, left": `(…, 0, 0)` against `(…, 7, 3)` |
| 9 | INNER-LIST-UNORDERED | `inner_list_helpers` | 2/2 | `:1512` "a refused rebuild changed the page" |
| 10 | VALIDATE-ZERO-TS | `row_i_enc_roundtrip` | 3/3 | `entry_codec.rs:554` "suffix 0, tag 0: Ok(())" |
| 11 | PRUNE-FIRST-ENTRY | `prune_marks_exhaustive` | 2/2 | `prune_marks.rs:380`, window `[b@15 Live]`: marks `[0]`, oracle `[]` |
| 12 | PRUNE-ELIDES-OVER-CHAIN | `prune_marks_exhaustive` | 2/2 | `:380`, `[Tomb@10, Chain@4, b@15]`: marks `[0]`, oracle `[]` |
| 13 | PRUNE-MARKS-CHAIN | `prune_marks_exhaustive` | 2/2 | `:380`, `[Live@10, Chain@4]`: marks `[1]`, oracle `[]` |
| 14 | PRUNE-ELIDES-OPEN-GROUP | `prune_marks_exhaustive` | 2/2 | `:380`, `[Tomb@10]` alone: marks `[0]`, oracle `[]` |
| 15 | PRUNE-IGNORES-W | `prune_marks_exhaustive` | 2/2 | `:380`, `[Live@15, Live@10]`: marks `[1]`, oracle `[]` |
| 16 | PRUNE-MARKS-PROVISIONAL | `prune_marks_exhaustive` | 2/2 for 16b, 2/2 for 16c | `:396`, `[ProvLive@MAX, Live@15]`: marks `[1]`, oracle `[]`. 16d (P1 negated) fails at `:380`; 16a (bare) survives (ruling 1) |
| 17 | SW-L02 | `lpid_held_scripts` (i) | 20/20 | `wb_unit.rs:1336` |
| 18 | SW-L07 | `lpid_held_scripts` (j) | 20/20 | `:1355` |
| 19 | SW-B02 | `lpid_held_scripts` (k) | 20/20 | `:1373` |
| 20 | SW-C06 | `leaf_past_cover_unmapped` | 20/20 | `:1426` |
| 21 | SW-C12 | `growth_race_level` | 1000/1000 | `wb_race.rs:905` |
| 22 | SW-C17 | `growth_race_inner` | 1000/1000 | `:1010` |
| 23 | SW-W07 | `latched_pin_restarts_for_flip` | 1000/1000 | `:1098` |
| 24 | SW-T02 | `entry_set_waits_for_mapleaf_latch` | 1000/1000 | `:1193` |
| 25 | OWN-3 | `entry_set_before_supersede` | 1000/1000 | `:1298` |

**The control** (the unmutated tip, on its own extract): `entry_codec` passes 3 of 3 runs, `prune_marks` 2 of 2 and `page_format` 3 of 3. `lpid_held_scripts` and `leaf_past_cover_unmapped` pass 20 of 20, and each of the five race tests 1000 of 1000.

**The systematic sweep** (the card's "For the gate"; `tools/spec_sweep.py`). There are 159 single edits. They cover `entry.rs` (59), `prune.rs` (32) and Work 1's new or changed functions in `page.rs` (68):
- `header`, `init`/`write_empty_body`, `init_body`/`reset_body`;
- `leaf_cell_cost`, `inner_cell_cost`, `shortest_separator`;
- `leaf_split_at`, `leaf_cells_with_pending`, `leaf_split`;
- `inner_split`, `inner_split_list`, `inner_split_point`, `inner_rebuild`;
- `leaf_cell`, `compact`.

The categories are the card's: every comparison flipped; every ±1 on a length or index; every early return and `?` on a check made a pass-through; every boolean of P1–P5 negated. Table rows and constants were added.

The binaries run stop at the first kill:
- for `entry.rs`: `entry_codec`, then `prune_marks`;
- for `prune.rs`: `prune_marks`;
- for `page.rs`: `page_format` and the lib's unit tests, then, for any survivor, the seed's `smoke`, `model`, `check`, `big`, `concurrent` and `faults`.

**132 are caught.** No mutant failed to build or to apply. Every survivor below passed every binary of its file.

**Equivalent or unreachable (14):**
- **SE25** (`same_group` compares one byte fewer): the byte it skips is the terminator's second, `0x00` in every entry key.
- **SP09** (`holds_chain` adds tag 8): a tag-8 entry is always at its group's head, and P1 skips it before `holds_chain` is read.
- **SP12** (the group scan starts at `start`): `same_group(k, k)` holds for every decoded key, so the scan takes `start` back in.
- **SP30** (P1 by tag, not suffix): `validate_entry` makes "provisional tag" and "suffix `u64::MAX`" the same set.
- **SP31** (the provisional suffix `u64::MAX − 1`): it differs only for a version at `ts = u64::MAX − 1` with `w = u64::MAX − 1`, 2⁶⁴ − 2 commits away. There it only under-prunes; every read at `S ≥ w` still sees that version.
- **SG36, SG41, SG45** (the right page's first reset removed, in `leaf_split_at`, `leaf_split` and `inner_split_list`): each rebuild resets its page anyway. The early reset only makes a right page of a bad length fail before `left` is rebuilt, and the page length is the store's fixed size.
- **SG37** (the Leaf check in `leaf_cells_with_pending` removed): an Inner `left` is still refused with `Corrupt` before any write, by `leaf_cell`'s length check or `leaf_find`'s kind check.
- **SG39** (`< 1` for `< 2`): no caller splits an empty leaf. `leaf_split` still refuses the degenerate window with `Corrupt`, and `leaf_split_at` answers `Invalid` for `Corrupt`; neither writes.
- **SG40** (`leaf_split`'s window up to `n`): every cost is at least 10, so `diff(m) < total` for every `m` in `1..n` and `m = n` never wins.
- **SG51, SG52** (`inner_split_point` admits `s = n − 1`, or `s = 0`). Take a list that overflows a page: `total > U ≥ 11·M`, with each cost at most `M = max_inner_cost`. Then `f(s) = 2·prefix(s) + c_s − total` steps by at most `2M`, with `f(1) < 0 < f(n − 2)`. So some `s` in `1..=n−2` has `|f| ≤ M`, while either end has `diff ≥ total − M > 10M`, and the ends never win. Only a direct call with a short skewed list tells them apart.
- **SG55** (`best` starts at 0): with `n ≥ 3`, `best` is overwritten at `i = 1`.

**Unpinned but safe (8; NIT lines):**
- **SG13, SG14, SG15:** `reset_body`'s zeroing of the flags and reserved bytes. Every caller's page has them at zero already.
- **SG38:** the "pending insert already present" refusal. It is A-2's, moved into the helper, for an input the tree never makes.
- **SG42, SG44:** the byte balance of `leaf_split` and `inner_split_list` with values or separators of skewed sizes. A bad balance can only overflow loudly, as `Corrupt`; `leaf_split` is the seed's and retires at A-4a-D.
- **SG53, SG54:** `inner_split_point`'s tie-break and its exact point. These are A-2's balance, moved unchanged; either choice keeps both sides within about `2M` of each other, so both fit.

**Findings (5; A-4a-F1):**
- **SP10, SP11:** `marks` with a key or value decode failure passed through (the cell taken as `ts` 1, or as a live value). No test feeds `marks` an undecodable cell, so the card's "Corrupt on failure" is unpinned.
- **SG30, SG31:** `leaf_split_at` refusing the legal `m = n − 1`, or `m = 1`. The test's only legal split is `m = 3` of 6, and its refusals are `m` ∈ {0, 6, 7}.
- **SG68:** `compact` admitting one byte of overlap (`cur + 1 < free_end`). The four probes all sit far below `free_end`. The gate's probe: two cells overlapping by one byte, on a page with no free space, compact to `Ok`, and `header` then refuses the page ("free space out of order"). The tip refuses it with `Corrupt` and leaves the page unchanged.

**The gate's own mutants** (at least two, aimed at the riskiest logic):
- **OWN-1 PRUNE-GROUP-BY-FULL-KEY** (every entry its own group, so P3 elides over the same key's older versions; a resurrection). Caught by `prune_marks_exhaustive`, `:380`.
- **OWN-2 COMPACT-REFUSES-LATE** (A-2-F1's refusal moved after the copy back). Caught by `compact_overlapping_cells`, `:1114`: the page changed.
- **OWN-3 SEP-FROM-FIRST-LEFT** (`leaf_split_at`'s separator from the left page's first cell, not its last). **UNCAUGHT** by every binary. On the only `leaf_split_at` fixture, `ckey(0)` and `ckey(4)` share the same 3-byte prefix with `ckey(6)`, so both pairs give the same separator. The gate's probe (left "a", "ba"; pending "bb"; `m = 2`) gets `[98]` = "b" from the mutant, below `last(left)` = "ba", so "ba" would route right; the tip passes. Finding, A-4a-F1.
- **OWN-4 LATCHED-RESTART-REPORTS** (a latched pin's restart fires `Restarting` before it answers). Caught by `latched_pin_restarts_for_flip`, 1000 of 1000.
- **OWN-5 INNER-REBUILD-WRITES-FIRST** (`inner_rebuild` resets the page before its fit check). Caught by `inner_list_helpers`, `:1485`: a refused rebuild changed the page.
- **OWN-6** (P3's chain test sees tag 4 only). Caught by `prune_marks_three_keys`.

## 6. The A-4c0-T merge (6d1731db; the scaffold moved)

**The files are disjoint.** A-4c0-T touched:
- `src/sync.rs`;
- `tests/harness/{clock,mod}.rs`;
- `tests/timed_wait.rs`;
- `tests/wb_support/fail.rs` (`TablePoison::condvar_wait_timeout`);
- its verdict.

**The merge.** In a scratch `--no-local` clone, `git merge-tree --write-tree 6d1731db 0c2986f5` is clean and gives tree `f6761d0fca21ccf6cc6caa712f1950431ec95035`. On that tree:
- `cargo clippy -p nucleus-store --all-targets -- -D warnings` exits 0;
- `entry_codec` (4), `harness_selftest` (22), `page_format` (16), `prune_marks` (2), `timed_wait` (16), `wb_race` (18) and `wb_unit` (23) all pass.

**What the fresh gate tested.** It used base 6d1731db for its diff checks and tested the card's own tree, on 4abe2f08. The promote's full gate will run the merged tree again.

No interaction was found.

## 7. Anomalies

1. **The v2 repository.** Each worker commit printed `error: Unable to create '/home/tyler/Workspace/neutron/.git/packed-refs.lock': Read-only file system`. The repository was not modified beyond what every card commit does. The details:
   - **Why `~/Workspace/neutron` is involved.** `~/Workspace/neutron-v3` and every card worktree are linked worktrees of `~/Workspace/neutron`; the card's gitdir is `~/Workspace/neutron/.git/worktrees/A-4a`. So every v3 commit already writes objects and its branch ref into that common dir, by design.
   - **The cause, from an strace of git 2.47.3 on a scratch repository.** After `git commit` renames the branch's ref lock into place, it deletes the worktree's `AUTO_MERGE` pseudo-ref. That deletion locks `<common>/packed-refs.lock`, and the runner's container mounts the common dir's top level read-only. So the failed call is a no-op deletion, made after the commit had landed.
   - **The checks at 13:2x:**
     - no `*.lock`, `gc.pid` or `gc.log` in the common dir;
     - `packed-refs` unchanged since 2026-11-05 12:20;
     - the v2 checkout's HEAD (`nucleus/v2-scaffold`, unchanged since 2026-10-10) and index (2026-11-24) untouched;
     - its status clean and level with origin;
     - `nucleus/v2-scaffold` last committed on 2026-10-18;
     - the worker's only ref change is `refs/heads/card/v3-A-4a`, whose reflog shows its creation at 11:05:49 and nine commits from 11:56:52 to 12:27:56.
2. **The RESULT's commit id is wrong.** The worker's RESULT gives `0c2986f5ca2a3fd0b4fc6b0b6f9c9a4c6e27f8ad`. The real tip is `0c2986f5cde7ede6b5f1d73e60878a0b1f18f24b`: only the first eight hex digits agree, so the worker invented the rest. This verdict uses the real id.
3. **The runner's retry overrode the card's ESCALATE.** The retry text, "Fix it within the same card", pushed the worker past Limit 1's ESCALATE-not-edit rule (ruling 0). The orchestrator's brief also omitted the deviation, though the worker put it first. Tooling is protected, so this is a report, not a card.
4. **The worker ran its mutants at 598b4d69,** before the two test-only commits (539ed1f7, 0c2986f5). The gate re-ran every row on the tip.

## 8. Notes

- NIT: row 16's wording should name its effect ("a provisional entry counts as the group's first `≤ w` version"), since the bare edit is equivalent (ruling 1). A directed `w = u64::MAX` case in `prune_marks.rs` would also pin P1's "never counts" and kill the bare edit, though §10.1 excludes that `w`.
- NIT: `compact`'s doc says that cells which "overlap each other are refused". The check, as A-2-F1 defines it, refuses only an overlap whose lengths sum past the cell area. A smaller overlap compacts into distinct copies and writes nothing outside the cell area. The error message has it right.
- NIT: `leaf_split`'s and `inner_split`'s first doc lines still call `right` "uninitialized". It must now carry its header, which the splits keep; the A-4a paragraph below each says so.
- NIT: `inner_route`'s comment, "separators are always the first key of the page to their right", is not true of `leaf_split_at`'s shortest separators. The routing is still right. A-4a-C is the first caller.
- NIT: `init_body`'s and `reset_body`'s zeroing of the flags and reserved bytes (5..8, 20..24) has no test (sweep SG13–SG15). Every caller's page already has them at zero:
  - `create`'s and `new_page`'s pages are zeroed;
  - split and rebuild pages have passed `read_header`.
  So the zeroing is equivalent on reachable input. A fixture with those bytes set would pin the documented behaviour.
- NIT: the "pending insert already present" refusal in `leaf_cells_with_pending` has no test in any binary (sweep SG38). It is A-2's refusal, moved, for an input the tree never makes: an insert of a present key replaces it and never splits with it.
- NIT: the byte balance of `leaf_split` and `inner_split_list` with values or separators of skewed sizes is pinned by no test (SG42, SG44). Their tie-break and exact point are not pinned either (SG53, SG54). These are A-2's balance logic, moved; a bad point can only overflow loudly.
- NIT: `inner_split_point`'s bounds `1..=n−2` can bind only on a short skewed list, such as `[M, 14, 14]`, which no overflow produces (SG51, SG52). A direct call would pin "both sides keep at least one cell".
- NIT: tags 2, 3 and 5 reach `marks` only through the three-key proptest (fixed seed), since the exhaustive shapes use tags {0, 1, 4}, as the card says. SP03–SP05 and SP07 are caught there.
- NIT: `entry_set_before_supersede`'s two `others < 16` bounds assert inside the scope, before the join (ruling 2).
- NIT: Acceptance line 3 runs `prune_marks_exhaustive` alone. `prune_marks_three_keys`, the card's proptest sample, runs only under line 1.

## 9. Follow-ups

**A-4a-F1** (tests only; for A-4a-C, the first caller of `prune::marks` and `page::leaf_split_at`, in its `btree_spec.rs` or `btree_split.rs`, which can call both directly).

The sweep found behaviours of R-tier code that the card states and no binary checks:
- **(a) An undecodable cell.** `prune::marks` must return `Corrupt` (XX001) for a leaf holding one cell whose key does not decode, and for one whose value does not decode. The sweep's SP10 and SP11, which treat such a cell as an ordinary entry or a live value and compute marks over it, survive every binary. Through the insert's L3, the same leaf must fail-stop, not prune.
- **(b) `leaf_split_at`'s legal bounds.** It must accept `m = 1` and `m = n − 1`, including `n = 2`, and put the right cells on each side. SG30 and SG31, which refuse them, survive.
- **(c) `leaf_split_at`'s separator pair.** After every split, assert `last(left) < s ≤ first(right)` with the test's own oracle, on a fixture whose left page's first and last keys differ in their common prefix with `first(right)`. The gate's fixture: left "a", "ba", pending "bb", `m = 2`, where the answer is "bb". OWN-3, which takes the first left key, gives "b" and survives. A wrong pair routes keys of the left page to the right one, a silent loss in the tree.
- **(d) `compact` at A-2-F1's boundary.**
  - Cells overlapping by one byte on a page with no free space (lengths summing to the cell area + 1) must give `Corrupt`, with the page unchanged.
  - Cells exactly filling the cell area must give `Ok`.
  - SG68 survives: it admits one byte of overlap, and on the gate's probe it compacts to a page that `header` refuses.

The cases are a few directed lines each. If A-4a-C's tests already pin a case at merge, A-4a-C's gate closes that item. Otherwise the next card that edits `tests/page_format.rs` and `tests/prune_marks.rs` takes it.
