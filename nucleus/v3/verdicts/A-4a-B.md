Card: A-4a-B
Class: impl
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-5 (max)
Gate-session: claude-code session 3d624008-52f7-46fa-b288-9444d233898d (T3 Code review sub-agent, the P gate of record for A-4a-B, tier R, effort max; requested by T3 thread 45584af2-e651-490e-862c-3402320cffa3; resumes a first gate run that a usage limit ended at about 17:30, whose scratch it re-verified rather than trusted; independent: this agent wrote neither the card nor the two GLM 5.4 runner attempts (to bc27dcf1), and is not the orchestrator)
Date: 2026-11-28
Gate-exit: GATE EXIT=0
Commit: bc27dcf180bd97e76e603f985ab6177ac5638ee7
Mutants: card rows 1-21, each on its own fresh extract, all caught at the test each names (the threaded rows 1, 2, 4 and 6 on 2 of 2 runs): READER-IO-UNDER-LATCH -> reader_restarts_on_cold_child; READER-WAIT-UNDER-LATCH -> reader_waits_for_load_unlatched; HEIGHT-DESCENT-UNCHECKED -> reader_height_bound; RESTART-KEEPS-EMPTY-MAPLEAF -> restart_drops_emptied_mapleaf; ALLOC-RETRY-LOWEST -> create_restart_bound, while restart_drops_emptied_mapleaf hangs and the --test btree_create binary never exits (R1); CREATE-WAIT-UNDER-MAPLEAF -> create_waits_for_load_unlatched; MAPLEAF-CREATE-AGAIN -> restart_finds_mapleaf_made; A4-NO-GROWTH -> create_grows_map; SEEK-BOUND-EXCLUSIVE -> get_seek_on_built_trees; CHILD0-LO-NONE, SEP-HI-UNCHECKED, G-SEP-LO-SKIPPED, G-LO-PRECEDENCE -> their btree_check tests; CHECK-NO-DECODE -> check_rejects_undecodable_entry and check_rejects_reserved_tag; CHECK-NO-HEADER -> check_rejects_wrong_kind_or_id; READ-POISONS -> read_faults_never_poison; CREATE-EXISTS-ACCEPTED and POISON-AFTER-RELEASE -> create_exists_is_damage; RESTART-ON-STOPPED -> create_restart_meets_poison (the budget's panic); H-MIN-IGNORED -> test_h_min_knob; H-LOWER-IGNORED -> height_bound_seams and reader_height_bound | own and sweep: 100 more (G01-G06, N01-N12, C07b, 81 sweep mutants over every changed function), every test run alone: 51 caught; 3 caught only as a hang (S-A10 a livelock and S-A22 a self-deadlock, both inherent; S-D03 only through R1's hang); 46 survive: 14 equivalent or unreachable, 13 unobservable at this card and judged by A-4a-C or A-4a-E, 19 findings (A-4a-B-F1; G03 -> A-4a-B-F2)
Followups: A-4a-B-F1, A-4a-B-F2

## Verdict in brief

**REWORK** on `bc27dcf180bd97e76e603f985ab6177ac5638ee7`, for one test defect (R1).

The engine code is sound. The reader, `check`, `create` and the allocation arm with its restart conform to S-STORE 7.25 §5.3, §5.4, §5.6, §6.1–§6.3, §6.6, §7.2–§7.3 and §9.2. Fail-stop holds on every path. The two `buf` seams cannot reach a production decision. The pin rule the worker asked about (note 2) is S-STORE's: see ruling 1.

The evidence:
- The scaffold's fresh gate passes on the tip (`GATE EXIT=0`).
- All 21 card mutants are caught at the tests they name.
- The tests are deterministic: 20 of 20 runs of each new binary pass on the pristine extract, and every new test runs in under 1 s (Limit 6).

The defect is `restart_drops_emptied_mapleaf`. Its controller asserts while T1 is paused, before it releases T1, so any change to T1's events deadlocks the test instead of failing it. Under the card's own mutant ALLOC-RETRY-LOWEST, run in the card's kill form (`-p nucleus-store --test btree_create`), the binary prints `create_restart_bound ... FAILED` and never exits. The card requires this test to record, release, join and only then assert.

Separately, a **rebase item for the orchestrator**, not a defect of the card. The tip merges into the current scaffold 17f5ee92 without a textual conflict, but the merged tree does not compile:
- A-3c-C changed `WriteBack::build`, and `with_writeback_at_floor_for_tests` still calls the old shape.
- A scratch probe that reshapes only that function passes the whole `nucleus-store` suite on the merged tree: 36 binaries, 343 passed, 0 failed.

The rework attempt should start from the current scaffold.

## The gate run

The scaffold's `fresh-gate.sh` and `git-env.sh` were extracted through the shallow `--no-local` clone, scaffold `17f5ee9242d853b4728155c6cd39cc1fb6508505`. It was run under `systemd-run --user --scope --quiet -p CPUWeight=10000 --`, from 18:44:05 to 19:12:36:

```
fresh-gate: commit bc27dcf180bd97e76e603f985ab6177ac5638ee7
fresh-gate: base 17f5ee9242d853b4728155c6cd39cc1fb6508505
fresh-gate: checks passed (5097 files hashed in 1.56 s)
fresh-gate: 2 file(s) matched through their eol conversion
STEP test EXIT=0
STEP clippy EXIT=0
STEP fmt EXIT=0
STEP deny EXIT=0
STEP wasm32 EXIT=0
STEP core-paths-selftest EXIT=0
STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)
STEP api-surface EXIT=0
GATE EXIT=0
```

No known load row and no zombie row appeared, so no step was re-run. The run covers Acceptance lines 1–7: the workspace tests, clippy with `-D warnings`, fmt, and the wasm32 build of `nucleus-env` and `nucleus-store`.

The gate also ran these checks on a fresh `git archive` extract of the tip:
- Acceptance line 8: both greps are empty.
- Acceptance line 9: the merge base is `ab44e2f9`, and every changed path is on Touch only.
- `src/btree/` holds exactly `mod.rs`, `op.rs`, `read.rs`, `alloc.rs` and `check.rs`.
- The seed's `tree.rs` and `pool.rs` are still present.
- The one `allow` is `btree_support/mod.rs:1`, with its comment.

## Scope

`git diff ab44e2f9 bc27dcf1` changes 15 files, all on Touch only, with 4,115 insertions and 0 deletions. No protected path is touched. Each changed file stays within its limit:
- **Limit 2 (`buf`):** one `#[cfg(feature = "test-hooks")]` field, `height_override`, initialised to 0 in `Pool::build`; `Pool::height_bound`; `Pool::lower_height_bound_for_tests`; and `Pool::with_writeback_at_floor_for_tests`.
- **Limit 3:** the `HeightBound` variant; its class arm and one doc bullet in `poison.rs`; one row and one match arm in `fs_unit.rs`.
- **Limit 4:** `pub mod btree;` directly above `pub mod buf;`, plus Work 9's two doc lines. The seed's lines and re-exports are unchanged.

Lint posture, PLAN §6.1:
- `src/btree/` has no `unwrap`, `expect`, `panic!`, `unsafe`, TODO or indexing.
- Its only `std` sync item is `std::sync::Arc`, for the hook type.
- Its two `as` casts are a `repr(u8)` discriminant in an error message, and the seed's `fill_factor` usize-to-f64, which is not a truncation.
- Every pub item is documented.

## R1: the defect (REWORK)

`tests/btree_create.rs`, `restart_drops_emptied_mapleaf` (lines 228–315) asserts inside its `thread::scope` while T1 is paused, or about to pause at an armed point:
- the `match` arms on the controller's events `panic!` at lines 264–265, 270, 292–293 and 298;
- the `expect`s at lines 274–282 fall before `steer.release("alloc")` at line 283;
- the `expect`s at lines 300–302 fall before `steer.release("pinned")` at line 303;
- T1 is spawned with a plain `s.spawn`, so when T1 ends early nothing reaches `steer.next_event()`. `Steer` has no done event, unlike `buf_support::spawn`, which sends one for `Pauser`.

So when T1's events differ from the script, the controller panics while T1 is still blocked at an armed pause, and the scope waits forever to join T1.

**Evidence.** Under card row 5, ALLOC-RETRY-LOWEST, on a fresh extract:
- `create_restart_bound` fails as the card requires, at `btree_create.rs:373` ("the tree is rooted at 6 after one restart"; left 1).
- `restart_drops_emptied_mapleaf`, run alone with `--nocapture`, prints `panicked at crates/nucleus-store/tests/btree_create.rs:293:22: T1's second restart: Seen("restart", Restart { cause: NeedMapLeaf(2), mutated: false })`. It then hangs until the gate's outer timeout.
- `cargo test -p nucleus-store --test btree_create`, the card's kill form ("Deterministic kills; `-p nucleus-store` and the named `--test`"), prints `test create_restart_bound ... FAILED`, then `test restart_drops_emptied_mapleaf has been running for over 60 seconds`, and never exits. The gate's 90 s outer timeout ended it, rc 124.

The same hang appears under the gate's own G01 (the restart drops the pin A4 just took), S-A04 (the allocation is passed no held MapLeafs) and S-D03 (the restart event always reports `NeedMapLeaf`). This test is the only one that sees S-D03, so S-D03 is caught only as a hang.

This breaks two things the card requires:
- Its "For the gate" rule for this test: it "records, releases, joins and only then asserts". `cards/A-4a.local.md` gives the reason for the rule: "so a mutant fails it instead of hanging it".
- Its rule that every mutant fails a test.

**Fix.** No design choice is involved:
1. Record each event the controller receives, and each `expect`'s result.
2. Release every pause (`steer.release_all()`).
3. Join T1, then assert, as the card's other three threaded tests already do.
4. Give `Steer` a done event, sent when T1's closure ends or unwinds. It is written as `buf_support::spawn`'s `DoneOnDrop` is for `Pauser`, so `next_event()` cannot block after T1 has ended.

**Re-gate check.** Card row 5, G01 (`self.held.push((r.leaf, pin))` replaced by `drop(pin); self.held.clear();`), S-A04 (`alloc_lpids(NEW_PAGES, &[], …)`) and S-D03 (`restart_cause` always `NeedMapLeaf(r.leaf)`). Each must make the whole `--test btree_create` binary fail, not hang.

## The merge with 17f5ee92 (rebase item, not a card defect)

- **Textual merge:** `git merge-tree --write-tree 17f5ee92 bc27dcf1` exits 0, with tree `74c72cb14782f033248d137685d68f0e8f208615`. No textual conflict.
- **Build:** the merged tree fails to compile.
  - `wb.rs:505` gives E0061: `WriteBack::build(&*file, cfg.page_size, &wb, &poison)?` passes 4 arguments where A-3c-C's `build` takes 5, the fifth being `sums`.
  - `wb.rs:515` gives E0308: `build` now returns `Built<P>`.
  - Both errors are in A-4a-B's `with_writeback_at_floor_for_tests`.
- **Probe (gate scratch only, nothing committed):** the merged tree with only that function reshaped, so that it computes `Sums` at `h_min` and destructures `Built`, passes `cargo test -q -p nucleus-store`: 36 binaries, 343 passed, 0 failed. No test expectation of this card moves under A-3c-C's reserve or its `IMAGE_RECORD_BYTES = 48`. A-3c-C's `sums()` takes a `fn` pointer with `H_MIN` built in, so the rebase must compute the sums at `h_min` itself.
- **The spec moves too:** the rebase takes S-STORE from 7.25 to 7.27. §5.2, §5.4, §5.6 and §9.2 changed, through S-OMICRON's dirty victim with no record and its claim order, S-PI's background-step height skip, and §9.2's "A restart is no failure". I read each change. None alters a rule this card builds:
  - a client read's 53200 still returns without the mark;
  - `create` has no descent;
  - `create` turns a restart into no mark (`try_reserve_with` answers `Ok(None)` for a pending flip, and no other call of the tree's returns `Restart` under its holds).

  Work 0 (a)'s STOP condition is literal ("later with no change to §5.1–§5.6 … §9.2"). The rework brief should state that it is cleared for these changes.

## Ruling 1: the restart's pin rule (worker note 2)

**What a restart must keep.** By S-STORE §5.6 "Restart" and §5.4's third term, a restart keeps exactly these and drops everything else:
- its reserved frames ("its reservation's pages");
- the pin of the page it found cold, if any (`create` finds none; A-4a-C's writer does);
- every MapLeaf pin the arm holds whose MapLeaf still has a free LPID for the retry. §5.6 says: "A restarted allocation keeps the MapLeaf pins its restart took", "so that its retry does not find them cold again". §5.4 counts these pins per thread, not in `R_MAP`, precisely because a restarted allocation "keeps these pins while it holds no latch and waits on the gate";
- S-MU's pins of the MapLeafs of the clean pages it will dirty ("and the MapLeafs of the pages it will dirty"; `R_MAP`'s).

For `create`, the only page it dirties is the new root, whose MapLeaf is the allocation's own MapLeaf, so the last two sets coincide. A-4a-C's writer adds the dirty-page pins. Before A4 pins another MapLeaf, the restart must drop the pin of every MapLeaf left with no free LPID, which is `emptied` ("before it pins another").

**The code does exactly this:**
- `op.rs:230–232`: `held.retain(!emptied)`, then `pin_mapleaf(r.leaf)`, then `held.push`;
- the reserved frames are kept across the restart;
- `alloc.rs:286–288`: A2 keeps, after `Taken`, the allocation's new pins and the held pins under which an LPID was taken.

**The worker's two forms:**
- **"Empty all held pins" (worker's survivor; gate G02):** this breaks §5.6's keep rule in general, but it behaves identically for `create`, where n = 1. A-3c's `plan` (L1, then L2 in `lpids.rs`) takes any free LPID under a held MapLeaf before it restarts. So a 1-LPID retry restarts while holding pins only when every held MapLeaf is in `emptied`, and dropping all of them is then dropping exactly those. The form becomes wrong at A-4a-C's n > 1 splits: a retry that needs 3 LPIDs and finds 2 free under A and none under B must keep A.
- **"Drop the pin A4 just took" (gate G01):** caught by `create_restart_bound`. It takes the freed LPID 1 under the evicted MapLeaf 0 and restarts a second time, which confirms the worker's note. It also hangs `restart_drops_emptied_mapleaf` (R1).

The card's suggested gate mutant ("a restart that drops the arm's held MapLeaf pins, so `create_restart_bound` restarts again") holds only in G01's form.

## Ruling 2: correctness against S-STORE

Ruled against §5.3, §5.4, §5.6, §6.1–§6.3, §6.6, §7.2–§7.3 and §9.2. §10 has no code at this card: the prune's application belongs to A-4a-C.

**The reader (R1–R4), against §6.2, §5.3, §5.4 and §6.6:**
- Every descent reads `H = height_bound()` from the root.
- It pins the root with `Hold::nothing()`; that pin may load or wait. `Unmapped` gives XX001.
- Each Inner page is latched shared and routed. The bound is the chosen cell's separator, or the inherited bound for the right-most child.
- It refuses depth `H + 1` before the pin.
- A child is pinned only if resident. On `None` (a page being loaded counts as not resident), the descent returns up the recursion, which drops every latch and pin. Only then does it fire `ReaderRestart` holding nothing and pin the cold page with `Hold::nothing()`. It keeps that pin until the next descent has pinned the page or passed it.
- A resident child is latched before its parent's latch is released.
- `get` answers the exact key. `seek_ge` answers the first slot at or after `from`, or descends again from the leaf's bound, where an entry equal to the bound belongs to the right subtree.
- The re-descent loop ends even on a damaged page. `page::inner_route` moves `hi` only to an index whose separator is greater than the key, so a chosen cell's bound is strictly greater than `from`.
- A descent holds at most the path's pins plus one cold pin (§5.4's path term).
- Mutants READER-IO-UNDER-LATCH, READER-WAIT-UNDER-LATCH, HEIGHT-DESCENT-UNCHECKED, SEEK-BOUND-EXCLUSIVE and 14 sweep mutants on the bound, the depth and the leaf's answer are all caught.

**`check` and `pages` (Work 7):**
- The seed's bound rules are ported exactly (X-0-F3, X-0-F3-F1).
- Each page is read through the pool and holds one latch and one pin at a time.
- Each header's kind must be Leaf or Inner and its id must be the page's LPID.
- Every leaf entry must decode by §7.2 and §7.3.
- An inner page at depth `H` gives 53200.
- `pages` is the same walk without the rules, sorted.

**`create` and the arm (A1–A5, against §5.6, §5.4 "The load", §6.3 and §6.8):**
- The entry check comes first, then the gate, then `GateAcquired`.
- A frame comes from `try_reserve_with(&Hold::gated(g))` unless one is already reserved. `None` or `Restart` there means `restart(NoFrame)`, which reserves with `Hold::nothing()`.
- The allocation (A1) is passed the held indexes. A3's restart hands A4 the whole `AllocRestart`, and the cause names only what the event reports.
- **A4 (the restart's MapLeaf step):**
  - it runs in a gated operation of its own;
  - it obtains the frame first, holding no latch;
  - then `grow_map`, then the MapInner's exclusive latch;
  - it checks `pin_resident` first;
  - it creates the MapLeaf only if no frame holds it and its ref is null;
  - on `Exists` it keeps the pin it is given;
  - before any load or wait it releases the MapInner's latch and the frame.
- `Taken` is the first mutation. A2 keeps the right pins.
- The root leaf is created at `g.epoch()`, with `init_body(Leaf)`:
  - `Exists` gives XX001, raised with the pin and the frame still held;
  - `Loading` means `wait_settled` holding no latch, then `create` again with the same reservation.
- The handle's root is the allocated LPID (I-ROOT-STABLE's creation half).
- Every `Hold` states the truth: gated for the attempt's try and for A4's calls; nothing for the NoFrame reservation and for the reader's pins.

**Fail-stop (§9.2):**
- **Mark before release:**
  - every error inside `create`, restarts included, ends in `Pool::fail_stop` with the whole `Op`, whose fields drop latch, then pin, then held pins, then allocation pins, then frames, then the gate;
  - A4's errors end in `fail_stop` with its own step;
  - `Exists` pushes the pin and the frame into the context before it returns the error. POISON-AFTER-RELEASE and the gate's own N02 (the Exists pin dropped before the mark) are caught.
- **Every acquisition checked:** every acquisition is a `buf` call with A-3c-B's checks. The tree adds none, and Limit 1's grep is empty.
- **The mark in every wait predicate:** the tree adds no wait; each wait it reaches is `buf`'s.
- **Client reads never poison:** a client read raises nothing (READ-POISONS caught). On an XX000 that a lower layer raised, the read drops what it holds and then broadcasts.
- **Entry checks:** `get`, `seek_ge`, `check`, `pages` and `create` all check the mark first.

## Ruling 3: the two `buf` seams

Both seams are confined to test builds and cannot change a production decision:
- **Feature-gated parts:** `height_override`, `lower_height_bound_for_tests` and `with_writeback_at_floor_for_tests` are all `#[cfg(feature = "test-hooks")]`. That feature is non-default and reaches only this crate's test builds, through the self dev-dependency.
- **`height_bound()` in production:** without the feature it is the field read `sizing.height`, the open's `H` (R-1-memory §4.5).
- **Who reads it:** only the tree, at `read.rs:160` and `check.rs:75`; no `buf` decision. `sizing()` is unchanged, and `height_bound_seams` asserts that it keeps reporting 5 after the bound is lowered to 3.
- **The lowering call can only lower:** `1 ≤ h ≤ sizing.height`. Outside that range it gives `Invalid` through `fail_stop` (XX000), which the gate's mutants S-B01, S-B03 and S-B04 confirm.
- **The floor constructor:** it is `with_writeback` at the Base with `h_min` in place of `H_MIN`, and the text is otherwise identical.
- **Reach:** no crate other than `nucleus-store` names either seam.

## Mutation evidence

Every mutant was run on its own fresh `git archive` extract of the tip, with `nucleus/v2` beside `nucleus/v3`. Each used a copy of a pristine target with `nucleus-store`'s and `nucleus-env`'s artifacts deleted, and built only the named test binaries, up to 6 mutants at once. Every test of those binaries was then run alone (`--exact`) under the gate's own outer timeout of 60 s; the tests contain no timeouts. The harness, the mutant definitions and every result are in `~/.cache/nv3-review/gate-A-4a-B/r2/`.

**Card rows 1–21 are all caught at the test each names.** The failure lines:
- READER-IO-UNDER-LATCH: `btree_read.rs:271`, the probe is false.
- READER-WAIT-UNDER-LATCH: `btree_read.rs:326`, the probe is false.
- HEIGHT-DESCENT-UNCHECKED: `btree_read.rs:353`, the read returns the entry.
- RESTART-KEEPS-EMPTY-MAPLEAF: `btree_create.rs:309`, one more pin on A.
- ALLOC-RETRY-LOWEST: `btree_create.rs:373`, the root is 1, not 6; plus R1's hang.
- CREATE-WAIT-UNDER-MAPLEAF: `btree_create.rs:455`, the probe is false.
- MAPLEAF-CREATE-AGAIN: `btree_create.rs:195`, `CreateReady` fires twice. This is the card's form, which keeps the ref check; the run-1 form that drops every check, C07b, is caught too.
- A4-NO-GROWTH: `btree_create.rs:124`, "the page map has no MapInner above MapLeaf 2".
- SEEK-BOUND-EXCLUSIVE: `btree_read.rs:158`.
- CHILD0-LO-NONE, SEP-HI-UNCHECKED, G-SEP-LO-SKIPPED, G-LO-PRECEDENCE: `btree_check.rs:131`, `:151`, `:203`, `:255`, where `check` is `Ok`.
- CHECK-NO-DECODE: `btree_check.rs:290` and `:311`.
- CHECK-NO-HEADER: `btree_check.rs:365`.
- READ-POISONS: `btree_read.rs:416`.
- CREATE-EXISTS-ACCEPTED: `btree_create.rs:514`.
- POISON-AFTER-RELEASE: `btree_create.rs:516`, the record is `None`.
- RESTART-ON-STOPPED: `btree_support/mod.rs:767`, "restart budget 3 exceeded".
- H-MIN-IGNORED: `btree_read.rs:484`.
- H-LOWER-IGNORED: `btree_read.rs:463` and `:353`.

The four threaded rows (1, 2, 4 and 6) were re-run on new extracts and caught again.

**The gate's own mutants and the systematic sweep: 100 more.** The sweep covered every changed function:
- `read_error`, `pin`, `get`, `seek_ge`, `once` and `level`;
- `Op::{run, finish, restart}`;
- `pin_mapleaf`, `MapLeafStep::run` and its two releases;
- `create_root` and `attempt`;
- `walk`;
- the handle's entry points and `restart_cause`;
- the three seams;
- the class arm.

The sweep mutants were comparisons flipped, ±1 on depths, counts and indexes, checks made pass-throughs, the booleans of A1–A4 and R1–R4 negated, and every `Hold` replaced by `Hold::nothing()`.

Results: 51 caught; 3 caught only as a hang; 46 survive.

The three hangs:
- **S-A10** (`Loading` without `wait_settled`): T3 re-creates in a loop and never fires `LoadWaiting`. This livelock cannot be told from a slow thread without a clock, so a hang is the only possible result.
- **S-A22** (A4 keeps the MapInner's latch while it pins): this is S-STORE's MAPLEAF-WAIT-UNDER-INNER, and it deadlocks the thread on its own latch. §15.1 judges it under the harness at A-4a-E.
- **S-D03:** caught only through R1's hang; see R1.

**14 equivalent or unreachable:**
- **G02** ("empty all held pins"): equivalent for n = 1 (ruling 1).
- **S-A13** (the root created as `Kind::Inner`): `init_body` rewrites the header's kind byte.
- **S-A14, S-D01, S-D02** (an entry check removed): the first `buf` call answers the same `Stopped`.
- **S-D05** (`pages` with the rules on): every tree it is called on is valid.
- **S-A16, S-A18** (A4's `frame_of` check, or its `pin_resident` shortcut, removed): `pin_resident` answers every resident MapLeaf, and `Pool::create` makes no second frame.
- **S-A21** (A4's `Exists` turned into an error): unreachable, because the MapInner's exclusive latch serialises the restarts that create.
- **S-A02** (`Err(Restart)` from the try passed on): unreachable for a gated hold.
- **S-A23** (A4 without its own `fail_stop`): every `buf` error reaching it was already raised by the call itself, and `run`'s `fail_stop` broadcasts after the release.
- **S-R16** (the root latch's error ignored): needs a latch error, which no test can make.
- **S-R13** (the old cold pin kept until it is replaced): its lifetime differs by one descent.
- **S-O06** (the restart drops the reservation): the retry reserves again.

**13 unobservable at this card:**
- **Need a pending flip:** S-A03, S-A19 and S-A20 (a gated `Hold` replaced by `Hold::nothing()`), S-O02 (the restart keeps the gate) and S-O05 (`finish` releases the gate first). A `Hold` changes behaviour only when a flip is pending and no free or clean frame is left (A-3c Work 8.5), and no test at this card runs a flip. A-4a-C's `t_split_reserve_order` and A-4a-E's forms run S1's flip.
- **N03** (A4 takes its frame under the MapInner's latch): this is S-STORE's MAPLEAF-FRAME-UNDER-INNER, listed on the A-4a row of §15.1's `t_alloc_restart_progress`, which A-4a-E judges.
- **S-O01** (a restart after the first mutation allowed): `create` never restarts after `Taken`.
- **S-O03, S-O07, S-A01:** the NoFrame branch is never reached.
- **G04** (the cold pin dropped): it matters only under eviction pressure.
- **G03** (R3 releases the parent before it latches the child) **and N07** (the parent kept latched down the whole descent): nothing changes a reachable page until a writer exists. N07 is equivalent. G03 goes to F2.

**19 findings, which go to A-4a-B-F1:**
- **G05, G06:** the root counted at depth 2 in the reader, and `>=` in `check`'s height rule. Both survive because no test reads or checks a tree of exactly `H` levels under bound `H`.
- **N01:** the emptied pin dropped after A4 pins the new MapLeaf, rather than before.
- **S-A06, S-A07, S-A08:** A2's kept pins dropped after `Taken`.
- **S-R12, S-R14:** an inner cell naming LPID 0, and a child that pins `Unmapped`, are each untested on the read side.
- **S-R15:** the read's broadcast after an XX000 is not asserted.
- **S-C01–S-C07, S-C09, S-C12:** `check`'s rejection rules for reach-once, key order, separator order, leaf depth, the empty inner page, cell overlap, a key at or above `hi`, and the right-most child's `hi`.
- **S-B02:** `lower_height_bound_for_tests(sizing.height)` refused. S-STORE 7.27's `t_height_bound` (c) raises the bound back to the pool's own value through this call.

## The tests against the card

- **Fixtures:** each of Work 10–12's 23 tests matches its card text. The gate traced the arithmetic of the fixtures:
  - `restart_drops_emptied_mapleaf`: LPIDs 5–7 taken under A = MapLeaf 1; U's root is 8, under MapLeaf 2; 3 dirty pins on A.
  - `create_restart_bound`: root 6 after 1 restart.
  - `restart_finds_mapleaf_made`: B is 4 and A is 5, both under MapLeaf 1.
  - `create_waits_for_load_unlatched`: K = 2.
  - `test_h_min_knob` and `height_bound_seams`: 26, 34 and 64 frames, as R-1-memory §4.2–§4.5 compute them.
- **Oracles:** the oracles are a `BTreeMap` and the built shapes. None of them calls the tree.
- **The other threaded tests:** `reader_restarts_on_cold_child`, `reader_waits_for_load_unlatched` and `create_waits_for_load_unlatched` record, release, join and only then assert. Each pauses its thread at a point where the thread holds what A-3a's hook table says, and the controller's probes need nothing that thread holds. `restart_drops_emptied_mapleaf` holds and probes correctly as well, but asserts before it releases (R1).
- **Runtime (Limit 6):** every test runs alone in under 1 s on the gate's debug build. The slowest is `get_seek_on_built_trees` at 0.84 s.

## Worker notes

1. **A-4a's card absent from the Base.** Cards are local-only files. `cards/A-4a.local.md` exists in the orchestrator's checkout, and the Base contains A-4a's merge. The missing file was a gap in the runner's context; the gate found no effect of it in the code.
2. **The restart's pin rule.** See ruling 1.
3. **The packed-refs.lock message.** It is harmless: the tip and its ancestry `350bb1e6`, `99688b3d`, `bc27dcf1` are intact on `card/v3-A-4a-B`.

## Notes

- NIT: on `get` and `seek_ge` errors, `read_error` runs twice (`read.rs`, then `mod.rs`), so a read's XX000 broadcasts twice. This is harmless.
- NIT: `FirstMutation` fires before A2 drops the held pins under which no LPID was taken. At that moment the thread may hold more than the event table's "the new MapLeaf pins". For n = 1 the two sets are equal.
- NIT: some module-doc test attributions are not pinned by the test they name, as the sweep shows. F1 closes each of them:
  - `check.rs`'s "Shape" rules are attributed to `check_accepts_a_valid_three_level_tree`, which only accepts;
  - `alloc.rs`'s A2 is attributed to `create_restart_bound`;
  - `op.rs`'s "drops the emptied ones … before it pins another" is attributed, but its order is not pinned;
  - `read.rs`'s broadcast is attributed to `read_faults_never_poison`;
  - `mod.rs`'s claim that an inner cell naming LPID 0 is `Corrupt` has no test.
- NIT: `with_writeback_at_floor_for_tests` accepts any `h_min`, while its doc says "a lower height floor". A raised floor is harmless in a test build.
- NIT: `one_caller_store` and `two_caller_store` assert inside helpers (Limit 5 says helpers return `Result`), and `Steer`'s budget is an `assert!`. These are the worker's choices, and both are visible.

## Follow-ups

**A-4a-B-F1** (test-only, R tier; P authors it, or folds it into A-4a-C or A-4a-E). Close the sweep's findings on this card's code, each with a deterministic kill, and correct the module docs' attributions to name the new tests:
- **(a) The height bound's boundary.** A tree of exactly `H` levels reads and checks under bound `H`. Kills G05 and G06.
- **(b) A2.** The LPID's MapLeaf stays pinned from `Taken` until the creation. For example, at `Allocated`, a same-thread hook's `evict_out(MapLeaf(x / f))` must not answer `Obtained`. Kills S-A06, S-A07 and S-A08.
- **(c) The restart's order.** The emptied MapLeaf's pin is gone before A4 pins another. For example, its pin count is read at A-3a's `CreateReady` or `Pinned` for the new MapLeaf. Kills N01.
- **(d) Read-side damage.** An inner cell naming LPID 0, and a child LPID that pins `Unmapped`, each give XX001 with no mark; and a read's XX000 broadcasts (`broadcast_count` grows). Kills S-R12, S-R14 and S-R15.
- **(e) `check`'s rejection rules.** One-damage fixtures for keys out of order or equal, separators out of order, a page reached twice, leaves at two depths, an empty inner page, overlapping cells, a leaf key at or above `hi`, and a key at or above the right-most child's inherited `hi`. Kills S-C01–S-C07, S-C09 and S-C12.
- **(f) The seam's upper end.** `lower_height_bound_for_tests(sizing.height)` is accepted. Kills S-B02; S-STORE 7.27 §5.4 (c) relies on it.
- **(g) A NoFrame restart.** `try_reserve_with` answers `None` under the gate, at the pool floor or with a flip pending and only dirty victims. The restart then reserves holding nothing and keeps the frame across the retry. Kills S-O03, S-O06, S-O07 and S-A01.
- **(h) The cold page's kept pin.** It survives the re-descent: an eviction attempted by a hook during the next descent must fail. Kills G04.

**A-4a-B-F2** (for A-4a-C, where the writer arrives). The reader's coupling (§6.2: "They hold the parent while they latch the child") is unobservable at this card, because nothing changes a page that a reader can reach. A-4a-C's tests must kill READER-PARENT-EARLY-RELEASE (G03: R3 releases the parent's latch before it latches the child) with a reader-against-split race on its own code. Neither A-4a-C's card nor A-4a-D's names a deterministic kill for it. Their COUPLING-EARLY-RELEASE is the writer's. A-4a-D's ported `concurrent_writers_and_readers` is a stress test whose readers assert only ascending keys and decodable values, which a reader that skips entries on a split child's wrong half would pass.
