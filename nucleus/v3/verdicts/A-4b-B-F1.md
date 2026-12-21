Card: A-4b-B-F1
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: T3 Code review sub-agent (Claude Opus 5.5, claude-opus-5-5), Claude Code session 74f446bb-545c-4aae-a2ca-15659a5762a1, launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3 as the gate of card A-4b-B-F1; it wrote neither the card nor any commit of the branch, and is not the orchestrator
Date: 2026-12-21
Gate-exit: GATE EXIT=0
Commit: 2ca67d301472deae684ae285a63175b3f093f37f
Mutants: each row on its own fresh `git archive 2ca67d30 nucleus/v3 nucleus/v2 | tar -x -m` extract (removed after its row), the edit count-asserted once, `cargo clean -p nucleus-store` then the named binary built and the named tests run by `--exact`, one row at a time, CARGO_BUILD_JOBS=4 | CONTROL -> pass (btree_space 2 passed; btree_spec t_height_bound_lowered 1 passed) | HEIGHT-SKIP-POISONS -> sweep_step_skips_a_tree_past_the_height_bound (A5 `:2646`, Some(OutOfMemory) vs None) | SWEEP-ERRORS-UNMARKED -> sweep_step_marks_on_its_rules_error (C2 `:2807`, XX001: None vs Some(DataCorrupted)) | HEIGHT-SKIP-BY-CLASS -> sweep_step_marks_on_its_rules_error (C2 `:2807`, PoolStarved: None vs Some(OutOfMemory)) | SKIP-NO-RELEASE -> sweep_step_skips_a_tree_past_the_height_bound (A5 `:2648`, [GateAcquired] vs the skip's two events) | G-DROP-MUTATED-GUARD (`&& !self.mutated` removed) -> equivalent, the card's Expected survivor (OP-2; reason below) | G-GUARD-NEGATED (`&& self.mutated`) -> sweep_step_skips_a_tree_past_the_height_bound (A5 `:2646`) | G-SKIP-BROADCASTS (`pool.broadcast()` added to the skip arm) -> sweep_step_skips_a_tree_past_the_height_bound (A5 `:2647`, broadcasts 1 vs 0) | G-BY-CODE (`e.sqlstate().code() == "53200"`) -> sweep_step_marks_on_its_rules_error (C2 `:2807`, PoolStarved) | G-BY-BOUND (`HeightBound { bound: 3, .. }`) -> sweep_step_skips_a_tree_past_the_height_bound (B3 `:2729`, the cascade case) | G-RUN-ANY-OP (the same skip arm added to `Op::run`, HEIGHT-SKIP-ANY-OP's form) -> btree_spec t_height_bound_lowered (`:1708`, "the gated operation's 53200 poisons", None vs Some(OutOfMemory)) | G-POS-RESET-ON-ERR (`step` resets `*pos` to `SweepPos::start()` on an error) -> sweep_step_skips_a_tree_past_the_height_bound (B3 `:2736`, the token's cascade lost) | G-SWAP-ERR-ARMS (the fail_stop arm before the skip arm) -> sweep_step_skips_a_tree_past_the_height_bound (A5 `:2646`) | UNCAUGHT: none; one equivalent (G-DROP-MUTATED-GUARD)
Followups: A-4b-B-F1-F1

## Verdict in brief

**MERGE-WITH-FOLLOWUPS** on `2ca67d301472deae684ae285a63175b3f093f37f`. These are two commits on the Base `ba2e7ce5`: 89fb6bd6 (src) and 2ca67d30 (tests). Tier R, P gate. The card was read at sha256 `26c2f028…`, with its Notes bullet "Opus revision (2026-12-21)".

- **Gate run.** The scaffold's `fresh-gate.sh` came from a shallow `--no-local` clone, scaffold id `ba2e7ce57b6a26ff64c8628d72b1e3b6119f26b7`, and ran under `systemd-run --user --scope -p CPUWeight=10000`. Its `fresh-gate:` lines report "checks passed (5205 files hashed in 1.62 s)" and "2 file(s) matched through their eol conversion". These steps passed: test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest and api-surface, each `EXIT=0`. The enforcement-tests step was `SKIPPED (no scripts/ or tools/ change)`. Literal last line: `GATE EXIT=0`. Logs are in `~/.cache/nv3-review/gate-A-4b-B-F1/fresh-gate.{out,err}`.
- **Scope.** The diff touches `op.rs` (+41/−0), `sweep.rs`, `mod.rs` and `tests/btree_space.rs`, all of them in Touch only, for +371/−9. `op.rs` loses no line. `Op::run` is byte for byte the Base's, so `insert`, `delete`, `create` and `pack_for_tests` still end every error through `fail_stop`; G-RUN-ANY-OP shows `t_height_bound_lowered` guards this. `btree_space` goes from 13 to 15 tests.

## Findings on the questions asked

1. **`Op::run_skipping` is correct.**
   - The skip arm is the `Done` arm's `self.finish(events)` followed by `return Err(e)`. `finish` drops, in order: created, new pages, path (each latch before its pin), cold, dirty pins, held, alloc pins and reserved. It then fires `GateReleased { mutated }` and drops the gate. That is the same end a `Done` gets.
   - The skip arm never touches the poison and never broadcasts. A5 and B3 check the class and the broadcast count, and G-SKIP-BROADCASTS is caught.
   - The skip arm is guarded by `skip(&e) && !self.mutated`. Every other `Err` falls to the unchanged `fail_stop` arm, which C2 checks for XX001 and for a non-height 53200.
2. **The predicate is the variant, not a class.** It is `matches!(e, StoreError::HeightBound { .. })`.
   - `HeightBound` is built only at `write.rs:320` (`descend`), `write.rs:463` (`insert`'s plan, under `Op::run`), `read.rs:242` and `check.rs:227`. The last two are client reads, which a sweep step never calls.
   - Other errors with SQLSTATE 53200 (`PoolStarved`, `OutOfMemory`, `BelowMinimum`) still mark. The `Starved` case catches HEIGHT-SKIP-BY-CLASS and G-BY-CODE.
   - A rule-made `HeightBound` is the one exception: see A-4b-B-F1-F1.
3. **The token keeps its resume position (§9.2 :654).** `*pos` is written only after `?`. B3 checks the kept cascade and A5 the leaf case. A8 shows the same token's next call, with the bound restored to 5, performs the step as if nothing had happened: merge `(3, 1, 2)`, free 2, then position `After(side_key(0x02, 9))`. G-POS-RESET-ON-ERR is caught.
4. **The `!self.mutated` guard cannot change any result today (OP-2).** Within a sweep step, `descend` runs only at the head of `leaf_step` (`sweep.rs:270`) and of `cascade_step` (`:473`), each straight after `begin`. Before either, `mutated` is false:
   - it starts false;
   - a restart after a mutation is refused as `Internal` (`op.rs` `restart`), so no attempt can re-descend after mutating;
   - `finish`, `junction` and `pack::step` as the sweep calls them never descend (`pack.rs:821`'s `descend` is in `for_tests` alone), and nothing past a mutation calls `read` or `check`.

   So `HeightBound` never reaches the arm with `mutated` true. The guard is defence for a later caller, and the spec's own reason ("it has changed nothing") supports keeping it. G-DROP-MUTATED-GUARD is equivalent, and no test is needed.
5. **Mutants.** All 4 of the card's mutants and 8 of the gate's own were run; 11 are caught and 1 is equivalent, with no UNCAUGHT row (table above). This covers the card's systematic sweep (1) to (7): (1) G-GUARD-NEGATED and G-DROP-MUTATED-GUARD; (2) SKIP-NO-RELEASE and G-SKIP-BROADCASTS; (3) HEIGHT-SKIP-POISONS; (4) HEIGHT-SKIP-BY-CLASS, G-BY-CODE and G-BY-BOUND; (5) G-RUN-ANY-OP; (6) G-POS-RESET-ON-ERR; (7) G-SWAP-ERR-ARMS. The `skip(&e)` negation is covered by SWEEP-ERRORS-UNMARKED's form (`true ||`).
6. **Docs, lint posture and the table row.**
   - Every Old and New block, cell and token is applied as the card gives it, and the module docs of `op.rs` and `sweep.rs` are true to the code.
   - No `unsafe`, `allow`, TODO, non-test `unwrap`/`expect`/`panic`, import or timing word was added. Clippy `-D warnings` and `fmt --check` passed in the fresh gate.
   - The worker's call on the `mod.rs` row is right. The bare tail `| yes, as above |` also ends `delete`'s row (`:342`), so the worker anchored the edit on the `sweep_step` row's own text. Only that row's last cell changed, and it changed to the card's exact text.
- **The tests assert their tables.** The A1 to A8, B1 to B4 and C1 to C3 values are as Work 4 gives them, and none is weaker. Every oracle is independent of the code under test (recorded bytes, the event log, the poison class, the broadcast count, `checked`, `leak_check`, `pins_on`).
- **The worker's claims hold.** The crate suite and the Acceptance results in the runner log are consistent with the fresh gate's test step, and every mutant line was reproduced here.

NIT: `mod.rs` `sweep_step`'s `# Errors` line "[`StoreError::HeightBound`] (no mark: below) for a descent past the pool's height" is longer than its neighbours. It is the card's New text verbatim, and rustfmt does not wrap comments.
NIT: the `sweep.rs` module doc's line "until the sibling is latched; the token is written only after `Op::run_skipping`" was lengthened the same way.

No SPEC item: §9.2 :646, :653, :654 and §5.4 :329, :340 at draft 7.28 are met for the step itself. The skip report, the skip itself and keeping the tree belong to B-3.

## Follow-ups

**A-4b-B-F1-F1: a rule's own `HeightBound` now skips unmarked, and `GcStep`'s doc says otherwise.** The predicate matches the variant wherever it came from, so a `GcStep::marks` that answers `StoreError::HeightBound` ends the step without the mark. It runs at S3, before any mutation. §9.2 :646 exempts only "a 53200 from the height bound". In addition, `GcStep::marks`'s `# Errors` (`src/btree/mod.rs:553-555`) still says "an error ends the step's operation through `Pool::fail_stop`", which is now untrue for that one variant. Nothing reaches this today: only test rules exist, and verdict A-4b-B `:83` already forbids a rule from doing I/O. It is a latent spec deviation and a stale doc, both outside this card's pinned edits (Limit 2), and are due before B-3 builds the real rule. Two fixes are possible: (a) document in `GcStep` that a rule must never answer `HeightBound`, and have `leaf_step` turn a rule's `HeightBound` into XX000 at the `gc.marks` call (§3.2 "Apply never sees it"), with a test in which a rule answers `HeightBound` and the store is marked; or (b) record that the step marks no rule error as a height-bound skip, by having the error carry its origin. The fix must not judge by `depth` or `bound` (this card's Do not).
