Card: A-3c-C-G
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: claude-code session ebcce413-6c52-4c39-b751-6a510a5829b1 (T3 Code review sub-agent, the independent P gate for A-3c-C-G, tier R; requested by T3 thread 45584af2-e651-490e-862c-3402320cffa3; this agent wrote neither the card, its pre-check amendments, nor any commit of the branch, and is not the orchestrator)
Date: 2026-11-30
Gate-exit: GATE EXIT=0
Commit: fe4c1c34ec9f42d991908381fc1c7fd87f59eb7c
Mutants: each row applied by exact, count-asserted replacement to one `git archive fe4c1c34 nucleus/v3 nucleus/v2 | tar -x -m` extract (restored byte-for-byte from a pristine copy between rows, checked by `cmp` at the end, then deleted), CARGO_BUILD_JOBS=4, one rebuild per row and the whole `ck_map` binary run once per row (owner's budget: once per row, not the card's twice) | 1 SS17 -> null_base_list_look; 2 SE01 -> e6_listed_under_latch; 3 SG02 -> root_image_ref_moved; 4 SS07b -> frame_take_before_unpin; 4a SS07 -> frame_take_before_unpin, ck_order map_take_under_latch; 4b SS06 -> frame_take_before_unpin (and e6_after_map_built), ck_order map_take_under_latch; 5 H-NULL-EARLY -> null_base_list_look; 6 H-NULL-LATE -> null_base_list_look; 7 H-REF-EARLY -> e6_listed_under_latch; 8 H-REF-LATE -> e6_listed_under_latch; 9 H-REF-CALLER -> survives (31 passed; the stated equivalent); 10 H-ROOT-EARLY -> root_image_ref_moved; 11 H-ROOT-LATE -> root_image_ref_moved; 12 H-FRAME-EARLY -> frame_take_before_unpin; 13 H-FRAME-LATE -> frame_take_before_unpin; 14-17 H-NONE -> null_base_list_look, e6_listed_under_latch, root_image_ref_moved, frame_take_before_unpin; OWN1 H-REF-AFTER (`latching()` after the MapInner's hold returns) -> e6_listed_under_latch; OWN2 SS07b' (take between `drop(g)` and the fire) -> UNCAUGHT (31 passed; expected, open question 1, A-3c-C-G-F1); correct build -> 31 passed
Followups: A-3c-C-G-F1

## Verdict in brief

**MERGE-WITH-FOLLOWUPS** on `fe4c1c34ec9f42d991908381fc1c7fd87f59eb7c`.

- **A-3c-C-E-F1 is delivered.** SS17, SE01, SG02 and SS07b each fail their test, forced by a pause on OS threads, with the failure the card predicts.
- Every `src/` hunk is exactly Work 1. With no hook installed, each new site is a `fire_wb` that returns (or nothing without `test-hooks`).
- All 13 placement rows behave as the card states.
- The one follow-up is the stronger SS07b′ check, which the gate recommends but which does not block the merge.

## 1. Gate run

- Scaffold `fresh-gate.sh` and `git-env.sh` extracted through the shallow `--no-local` clone. The printed scaffold id was `0bbbd81fb208bcfb917470a0140e96c94e81d007`, with no `EXTRACT FAILED`.
- Run in the foreground under `systemd-run --user --scope --quiet -p CPUWeight=10000 --`, with `CARGO_BUILD_JOBS=4` and `CARGO_TARGET_DIR=~/.cache/nv3-target/gate-A-3c-C-G`, on the full id `fe4c1c34ec9f42d991908381fc1c7fd87f59eb7c`. stdout and stderr were captured to files.
- `fresh-gate:` lines:
  - `fresh-gate: commit fe4c1c34ec9f42d991908381fc1c7fd87f59eb7c`
  - `fresh-gate: base 0bbbd81fb208bcfb917470a0140e96c94e81d007`
  - `fresh-gate: checks passed (5168 files hashed in 2.81 s)`
  - `fresh-gate: 2 file(s) matched through their eol conversion`
- STEP lines: test, clippy, fmt, deny, wasm32, core-paths-selftest, api-surface-selftest and api-surface each `EXIT=0`; enforcement-tests `SKIPPED (no scripts/ or tools/ change)`. The `test` step covers the whole workspace, including A-3c-C-E's `ck_order`, `ck_reserve` and `fs_harness` with the new scheduling points (the card's harness item). There were no `FAILED` or `panicked` lines.
- Literal last line: `GATE EXIT=0`.

## 2. Scope and merge

- `git diff 1c68e4b0...fe4c1c34 --stat` lists exactly the five Touch only files: `pool.rs` +34, `step2.rs` +2, `cmap.rs` +14 −4, `evict.rs` +2 −1, and `ck_map.rs` +816 −0. No protected path is touched.
- The scaffold has moved to `0bbbd81f` (A-4a-E-B, C-2f and C-2-SPEC-4). Neither change touches `src/buf/` or `tests/ck_map.rs`.
- `git merge-tree --write-tree nucleus/v3-scaffold fe4c1c34` is clean (tree `941385da`, exit 0).

## 3. Code review (tier R: every changed function)

**Limit 1: each site changes nothing when no hook is installed.**

- Every new fire goes through `Pool::fire_wb`. That is `if self.wb.is_some() { self.fire(..) }`, and `fire` is `let _ = (..)` without `test-hooks`. With `test-hooks` and no hook, it takes and releases the hook mutex and returns.
- No fire's arguments have a side effect:
  - `key`, `NO_FRAME` and `NO_KEY` are constants or copies.
  - `p.frame()` is a field read.
  - `FrameId(u32::from(level))` is pure.
- `step2.rs`:
  - The `MapFrameUnlatched` fire sits between `drop(g)` and `drop(p)`. `p` is still live, so `p.frame()` is valid and the pin is held, as its doc says.
  - The `MapNullBase` fire is inside the choice closure's `None =>` arm, before the reserve look. It holds the MapInner's latch and no mutex, as its doc says (`BodyCell::with` runs the body outside the cell's mutex; the doc of `with` is updated to name it).
- `cmap.rs::set_image_ref`: the fire is inside `if level == root_level`, after `let mut set = false;` and before `node.cell.with`.
  - It holds nothing.
  - On a moved root the `continue` re-enters the loop. The non-root branch is taken there (the level now differs), so the point fires once per set on every path the tests reach.
  - A loop that found the root still at `level` but under a new `rid` would fire again. `cmap.push` gives every MapInner a fresh id, so that is a new root at the same level, which a growth never makes.

**`latching` keeps E6's semantics.**

- `set_mapleaf_ref` gains `latching: &dyn Fn()`, called exactly once, after `leaf_parent` and `j` succeed and before `parent.cell.with`.
- On the two early error returns it is not called. Its doc says "after the MapInner is found", which matches.
- The closure E6 passes is `|| self.fire_wb(HookPoint::MapLeafRefLatching, key, f)`. It captures by reference, mutates nothing and returns `()`.
- The body under the latch is unchanged: set the ref, `names`, `clear_pending`. So `listed` is still read in the hold that sets the ref.
- `set_mapleaf_ref` has one caller (`evict.rs:423`; `git grep` on the tip).
- With no hook installed, E6's observable sequence is unchanged. With a hook, the only addition is one firing between `MapLeafRefSetting` and the latch request.

**Each test (Limit 3).**

- Each is a top-level `#[test]` on `buf_support::spawn` threads with `Pauser` wrapped in `m4_budget`. `ReleaseAllOnDrop(&pz)` is the first local of every `thread::scope` closure.
- The guard is sound. `Pauser::release_all` marks every pause `Released`, both armed and paused, and notifies. So any `?` or `Err` return, and the scope's implicit joins, end. No path re-arms a pause after a `release_all`.
- Every deciding wait has its escape reported before the thread that could cause it is spawned or released:
  - `null_base_list_look`: `LatchQueued` on MapLeaf 3.
  - `e6_listed_under_latch`: `MapLatchParked` on MapLeafs 0..=3.
  - `root_image_ref_moved`: `MapLatchParked` on MapLeaf 16.
  - `frame_take_before_unpin`: `LatchQueued` on MapLeaf 1.
- Each controller records an unexpected event, calls `release_all`, joins and fails after the scope. None waits for a second expected event after an unexpected one.
- Every test reads what the card pins, at the point the card pins:
  - the `(pins, holders)` pair at the frame pause, before W is spawned;
  - `slot_use(s1.slot)` at E's pause and after E's join;
  - `map_shape().root_level` once G ends;
  - `image_record` and `reserve_find` once Y ends.
- No clock words, and `ck_map.rs` loses no line (Acceptance line 5 passes in the runner log).
- No row hung the binary: 21 mutant builds, each whole binary in at most 0.43 s.

**Host smoke:** the card has no `## Host smoke` section, so there was nothing to run.

**Interim Acceptance rule:** lines 2 and 3 grep exact passed counts (`4 passed`, `31 passed`). No line is weak.

## 4. Mutants

Each row was applied to one extract of `fe4c1c34` with `nucleus/v2` beside it. The binary was rebuilt and the whole `ck_map` binary run once. The extract was restored from a pristine copy between rows (`cmp` clean at the end) and deleted afterwards. The correct build on the extract gave `31 passed`.

| Row | Result | Deciding message |
|---|---|---|
| 1 SS17 | caught: null_base_list_look | `after` = `[Seen(MapRecheckLooked, MapLeaf(3), ..)]` alone |
| 2 SE01 | caught: e6_listed_under_latch | "slot 11 … was kept by E6" (leaked) |
| 3 SG02 | caught: root_image_ref_moved | "root is at level 2 after C … C undid the growth's level" |
| 4 SS07b | caught: frame_take_before_unpin | "the reserve holds a copy of MapLeaf 1 at index 0" |
| 4a SS07 | caught: frame_take_before_unpin; ck_order `map_take_under_latch` (violation, `Some(0)`) | as row 4 |
| 4b SS06 | caught: frame_take_before_unpin, e6_after_map_built; ck_order `map_take_under_latch` (violation, `Some(0)`) | as row 4 |
| 5 H-NULL-EARLY | caught | `after` starts `MapSourceSlot` |
| 6 H-NULL-LATE | caught | decided by `Seen(LatchQueued, MapLeaf(3), FrameId(41))` |
| 7 H-REF-EARLY | caught | E's first event `Arrived(MapLeafRefLatching, MapLeaf(2), FrameId(29))` |
| 8 H-REF-LATE | caught | C's first event `Seen(MapLatchParked, MapLeaf(0))` |
| 9 H-REF-CALLER | survives (31 passed) | the stated equivalent; the pre-check's joint forms not re-run |
| 10 H-ROOT-EARLY | caught | first event carries `FrameId(1)` |
| 11 H-ROOT-LATE | caught | decided by `Seen(MapLatchParked, MapLeaf(16))` |
| 12 H-FRAME-EARLY | caught | `(1, Exclusive)` at the pause |
| 13 H-FRAME-LATE | caught | `(0, Free)` at the pause |
| 14 H-NONE `MapNullBase` | caught | `Seen(LatchQueued, MapLeaf(3), FrameId(41))` |
| 15 H-NONE `latching()` | caught | `Done("E")` |
| 16 H-NONE `MapRootLatching` | caught | `Done("C")` |
| 17 H-NONE `MapFrameUnlatched` | caught | `Done("C")` |
| OWN1 H-REF-AFTER: `latching()` after the MapInner's hold returns | caught: e6_listed_under_latch | E's eviction fails: "superseded home … its slot is already free". With E paused after its read, M5 frees the slot, and E's `supersede_mapleaf` meets it freed. |
| OWN2 SS07b′: take between `drop(g)` and the fire | **UNCAUGHT** (31 passed) | expected; see §5 and A-3c-C-G-F1 |

The pre-check's results (`~/.cache/nv3-review/A-3c-C-G-card/PRECHECK.md` §3) agree row for row.

## 5. Open questions

1. **SS07b′.** The ruling stands: it is judged by row 4 and closed for this card. This gate re-ran SS07b′ (OWN2) on the tip, and the card's test passes it, as the pre-check found.
   - The gate's view: the stronger form is **worth having but not needed to merge**.
   - SS07b′ breaks the same sentence as SS07b ("the take from a frame is made under its latch"). On the hooked code it is a one-statement move that nothing in the suite sees.
   - The pre-check showed (rows P to P+4b) that a pause under the frame's latch, with `taken_to` read there, kills SS06, SS07, SS07b and SS07b′ in one thread, deterministically.
   - This is recorded as A-3c-C-G-F1 for the orchestrator to schedule or drop. It is not a defect of this card, which implements its pinned design exactly.
2. **OS threads in place of a harness variant.** Accepted as within F1. Every kill is forced by a pause, with no dependence on a schedule.
3. **Row 9.** Confirmed equivalent on the tip (survives). "The reason for the site, not a kill" holds. OWN1 also shows the site's other edge is tight: firing after the hold is killed.
4. **`MapRootLatching`'s level in its frame.** Accepted. Row 10 is killed by the frame alone.

## 6. Findings

- No defect.
- NIT: in `null_base_list_look`, `y.join()` runs while C is paused holding `(1, 0)`'s latch. It ends only because Y takes no map latch (the card's Notes; the same join as `null_base_order`). A later change that made a first touch take a map latch would hang this join rather than fail, since Y's map-latch park is not reported. This is the card's pinned design.
- NIT: Mutants asks for two runs of the named test per row; under the owner's budget each row was run once, in the whole-binary run, which includes the named test.

## Follow-ups

**A-3c-C-G-F1** (SS07b′, the take between `drop(g)` and `MapFrameUnlatched`).

- The four tests leave one form of M4 (ii)'s take-under-latch rule unseen: the take moved to just after `drop(g)`. It passes the whole suite (this gate's OWN2; the pre-check's 4c).
- A follow-up card adds a deterministic check at a point under the frame's exclusive latch, after the take, that reads `image_map_info().taken_to` (the pre-check's design (b), rows P to P+4b: `(1, Exclusive)`, `taken_to == 2`; each of SS06, SS07, SS07b and SS07b′ gives `taken_to == 1`). It can do this either by moving `MapFrameUnlatched` before `drop(g)` with its doc changed, or by a fifth test-only point beside it. It keeps or replaces the W observation as that card decides.
- It is not a merge blocker, because the orchestrator's ruling closed open question 1 on row 4. The gate recommends it because the window costs one statement to open.
