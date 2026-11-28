Card: ENF-HARDEN-1
Class: test
Card-gate: P
Verdict: MERGE
Gate-tier: P
Gate-model: claude-opus-5-5 (high)
Gate-session: claude-code session 8314fd15-60c7-4209-9e6a-ac01d7234228 (T3 Code review sub-agent of T3 thread 45584af2-e651-490e-862c-3402320cffa3; independent P gate; it wrote neither the card nor any ENF-HARDEN-1 commit)
Date: 2026-11-28
Gate-exit: GATE EXIT=0
Commit: f70cfbd7d0ec40f18869aedd882f4077f200ee9b
Mutants: each planted by this gate's own planter (written from the card text, exact-match edits, each count checked) in a fresh `git archive f70cfbd7 nucleus/v3 .forgejo | tar -x -m` extract, the extract's diff against the pristine one checked; whole suite per lane, each in its own nested user+mount namespace with an empty tmpfs on /run/user/1000; at most six lanes at once. Z-2 -> Z: a zombie counts as dead (+ XZ-b row, both zns rows); Z-3 -> Z: a zombie counts as dead; HD-1 -> Z: a reaped leader whose LIVE member holds the group is not dead (alone); O-1 -> Z: an undecodable comm still gets an answer, Z: a live process is not dead (res answers), Z: a live one is killed first (42 FAIL in all); O-1-in (control) -> nothing (971 ok on its third run; two runs red on the known Z K premise row only); O-2 -> Z: a stopped process is not dead (alone); PG-3 -> Z: a missing pid file counts as dead; HD-2 -> XZ-b row and both zns rows; HD-3 -> the XZ-g row; O-3 -> K and the Z K zns row (19 FAIL); O-4 -> K and the Z K zns row (4 FAIL); Z-1 -> both XZ zombie rows and both zns rows; Z-4 -> XZ-b, XZ-c, K, BG and both zns rows (7 FAIL); Z-5 -> Z: a live one is killed first (alone); SM-1 -> the three `runner mask: two runs:` rows; SM-2 -> runner opt-in: a missing listing fails the masked row (alone); XOD (mask off + foreign deleter, 2674 cycles) -> MASK-NONE, MASK-UNDOABLE, nesting, path-strip, the four opt-in rows, the mask-off premise, two two-run rows (36 FAIL). Own: G-1 STALE-PROBE-NAME (MSK_MARKNAME exported as a name no marker has) -> two runs: with the mask off ... not blinded; G-2 LISTING-NEVER-HAPPENED (msk-rt.sh lists a missing dir) -> MASK-NONE and two runs: another run's marker removal; G-3 PID-NAMED-MARKER (mark_new names the marker by $$) -> the three two-run rows. No mutant UNCAUGHT.
Followups: none

## Summary

The card does what its three follow-ups ask, inside the owner's word (QUEUE head line 11-28 02:2x, items 5 and 7). `_state()` is the ENF-ZOMBIE-1 verdict's text byte for byte, the comments are as specified, and the new rows pin every contract item that had no row. The per-run marker closes the race: with the mask off and a foreign deleter beside it, the mask rows still fail. Two pristine suites sharing one runtime dir pass every marker and mask row. The fresh gate is green, and no load row failed in it. Every named mutant and my three own are caught. One file changed. I found no defect, so the verdict is MERGE; the NITs are below.

## Fresh gate (GATE-PROMPT step 1, Fast-track)

- Scaffold clone `--no-local --depth 1` of `nucleus/v3-scaffold`: `08bbd9fab485baf19706e5e5a413fcb76a551c96`; both blobs extracted, no EXTRACT FAILED. The card's merge-base is `f7e6c715`; the scaffold moved since to 08bbd9fa (NB-1 and C-2-SPEC). Neither touched this file.
- Run as `systemd-run --user --scope --quiet -p CPUWeight=10000 -- env PATH=… CARGO_TARGET_DIR=~/.cache/nv3-target/gate-ENF-HARDEN-1 bash $fg/fresh-gate.sh f70cfbd7d0ec40f18869aedd882f4077f200ee9b`, 05:24 to 05:58, alongside my mutant lanes (load 13–27). stderr empty, exit 0.
```
fresh-gate: commit f70cfbd7d0ec40f18869aedd882f4077f200ee9b
fresh-gate: base 08bbd9fab485baf19706e5e5a413fcb76a551c96
fresh-gate: checks passed (5014 files hashed in 2.35 s)
fresh-gate: 2 file(s) matched through their eol conversion
STEP test EXIT=0
STEP clippy EXIT=0
STEP fmt EXIT=0
STEP deny EXIT=0
STEP wasm32 EXIT=0
STEP core-paths-selftest EXIT=0
gate: enforcement-tests runs: the change touches the tooling: nucleus/v3/scripts/test-enforcement.sh
STEP enforcement-tests EXIT=0
STEP api-surface EXIT=0
GATE EXIT=0
```
- Enforcement inside fresh-gate's container: 971 ok, 0 FAIL. All 17 `runner e2e: Z:` rows passed, as did MASK-NONE, the five opt-in rows (the new missing-listing row among them), the three PER-RUN-MARKER rows, the mask-off premise and FG-NOHIDE with its premise. No known load row failed, so nothing was re-run.

## Scope (step 2)

`git diff nucleus/v3-scaffold...HEAD --stat` touches one file: `nucleus/v3/scripts/test-enforcement.sh`, +195/−26. The card's Acceptance lines 2 and 3 exit 0 on the tip. Row count: 814 at the base, 825 at the tip, so 11 rows were added (6 Z, 1 missing-listing, 4 two-run) and none removed. The removed lines are only the replaced texts: the old `_state()`, the old comments, the old marker touch, rm and reads, the 4-pid loop, the 500 wait and the "four pids" title. Per Limit 2, exactly one row was renamed and five rows had their command changed. No load-timing row, threshold or silence budget changed.

## Check 2: `_state()` and the comments

- The card's own check, `diff <(sed -n '58,81p' verdicts/ENF-ZOMBIE-1.md | sed 's/^  //') <(awk '/^def _state\(\):$/,/…kill-based answer$/' scripts/test-enforcement.sh)`, run on the tip's blobs, prints nothing: byte for byte.
- res()'s comment matches card Work 1b. Lines 3201–3204 are unchanged.
- The zns comment cites the CT note as Work 1c says. The CT note is still present, at line 3548.
- The kill arms and the order "state read, kills, answer" are untouched, and so is `dead = lambda: gone if state == "?" else state in (None, "Z")`.
- Z-2 and Z-3 are retargeted at `stat()`'s `rsplit(b")", 1)[1]`, and both are caught by `Z: a zombie counts as dead`.

## Check 3: judgement calls

- **J1 (XZ-h for "(res answers)"): ACCEPTED.** `res()` SIGKILLs a live pid before it answers, so after the `expect_no` row XZ-d is the keeper's zombie and the QUEUE's literal row would read it dead. Run first instead, the literal row would kill XZ-d and make the `expect_no` row pass trivially. A second live child is the only way to keep both rows without removing one. Title and EXPR are the QUEUE's. The row does what it is for: under O-1 it FAILs where the `expect_no` row passes vacuously.
- **J2 (three two-run rows plus a missing-listing row): ACCEPTED.** These rows only add checks, and each one bites: SM-1 and G-3 fail all three two-run rows, G-1 fails the mask-off row, and SM-2 fails the missing-listing row.
- **J3 (MASK-NONE requires `listing=0`): ACCEPTED.** It tightens the check, and my G-2 shows it works: when the listing never happens, MASK-NONE goes red, where the old check would have passed. Moving from the fixed name to the run's own name loses nothing. Only this run removes its marker, so under a mask that is really off the marker is in the listing.
- **J4 (new keeper children's stdio to /dev/null): ACCEPTED.** No row reads their output. Without this, a survivor under a kill-dropping mutant holds the suite's pipes open.
- **J5 (premise wait 500 → 4000 iterations): ACCEPTED.** This waits for a premise, not for a timing under test. The keeper's two new waits are bounded at 1500 × 0.02 s each, and 80 s outlasts their sum. If the keeper never becomes ready, the premise row still FAILs.
- J6 (XZ-none premise): accepted. It adds a requirement.
- None of these weakens an existing check.

## Check 4: the race (per-run marker)

- **SM-1** (the shared fixed path, back) fails exactly the three `runner mask: two runs:` rows. That lane also failed one E row in the known silence-kill shape (`"silence_s": 1`, "no output at all after 0 min").
- **XOD** (the runner's `hide.insert(0, …/run/user/<uid>)` replaced by `pass`, with a foreign `nv3-suite-marker.foreign` touched and removed every 50 ms in the same runtime dir, 2674 cycles) gave 935 ok and 36 FAIL. MASK-NONE, MASK-UNDOABLE, the nesting row, path-strip, all four opt-in rows, the mask-off premise and two of the two-run rows are red. The mask rows are no longer blinded. The two-run row that stays ok is `two_runs_this_rm`, which reads only an opt-in listing, as expected.
- **PAIR**: two pristine suites started together in ONE isolated runtime dir, run twice.
  - In all four suite runs, all 16 marker and mask rows were ok, and the runtime dir was empty afterwards.
  - Run 1: a 970/1 (`runner e2e: E: premise: run 1 passes`, the known silence kill) and b 970/1 (the known Z K row).
  - Run 2: a and b each 970/1, both on the known Z K row.
  - Those are the only failures, all known load rows (below). None of them is a marker or mask row.
- **PRISTINE**, alone in its own runtime dir: 970/1 on the known Z K row; the re-run gave 971/0, rc 0.

## Check 5: own mutants (marker path)

- **G-1 STALE-PROBE-NAME**: `export MSK_MARKNAME=$MARKNAME` replaced by `export MSK_MARKNAME=nv3-suite-marker.stale`. With the real mask on, the masked check passes either way. The mask-off two-run row FAILs because the probe's name is not in the listing. That row is what proves the probes read the run's real name.
- **G-2 LISTING-NEVER-HAPPENED**: msk-rt.sh's `ls -A "$1"` replaced by `ls -A "$1/no-such-dir"`. MASK-NONE and `two runs: another run's marker removal` FAIL (`listing=2`).
- **G-3 PID-NAMED-MARKER**: `mark_new` names the marker `nv3-suite-marker.$$`, which is per run but not per call. The three two-run rows FAIL. The rows demand a fresh name for every caller, which `mktemp` gives.

## Known load rows (FAST-TRACK §3), verbatim. None in the fresh gate

My 28 lane suites ran at load 13–27, beside the fresh gate and other sessions. Each failure below is one of two known shapes, and each lane that a known row alone made red was re-run once:
- `FAIL runner e2e: Z: K's SIGTERM shape passes under a PID 1 that reaps no orphans` with `premise failed: nothing holds the group of <pid> (no zombie: the adopter did not work)`. It appeared in PRISTINE, PAIR-b, G-1, G-2, Z-3, HD-3, O-1-in (twice), PAIR2-a and PAIR2-b. This premise runs before `res()`, so the card's code cannot cause it: the row's 1 s `E2E_SIGTERM_AFTER` fires before the forge holds its group. That is the implementer's anomaly 5 (the brief calls it anomaly 2), and I agree with it. Under Z-1, Z-2, Z-4, HD-2, O-3 and O-4 the same row fails in the `[XKZ] attempt 1` shape, which those mutants explain.
- `FAIL runner e2e: E: premise: run 1 passes` (PAIR-a, G-1) and `FAIL runner e2e: E: the gate's verdict between runs is not a violation` (SM-1, XOD, G-2), each showing `no output at all after 0 min (provider stall?); restarting opencode` and `"silence_s": 1`. This is the fake-opencode silence-kill row.
- `FAIL premise: GUC: a -c core.untrackedCache=true beats the environment` (PG-3, beside its named row).
- Re-runs: PRISTINE2 971/0; O-1-in3 971/0; PAIR2 as above, known rows only.
- Lost log: the O-1-in2 log (970/1, the known Z K premise row) was overwritten when I mistakenly launched that lane id again. The result above was read before it was lost.

## Sweep over the changed code (tier R)

- **`_state()`**: the verdict's text, which the card fixes. The fields after the last `)` are state, ppid, pgrp, and `s[2]` is pgrp (HD-3 confirms this). The leader's own entry matches the scan only when it is a live group leader, which is correct. A member that exits between `open` and `read` gives ESRCH, an OSError, and the whole answer falls back to "?", the kill-based answer. This race is transient and harmless, and it belongs to the verdict text, not to this card.
- **The keeper**: XZ-g's member is forked before `echo $!` and inherits the group of the `process_group=0` leader. The leader is killed and reaped, the member is adopted by the subreaper and stays live (HD-1 confirms this). XZ-e waits for `T`, and XZ-f waits for its comm bytes; both waits are bounded and exit without `XZ.ready`. Python 3.13 provides `process_group`.
- **`rt-listing` and `mask-off-seen`**: `finish_contained` returns stdout plus stderr, and raises on timeout, so neither path can exit 0 without a listing. The mask-off check requires an exact token, and the masked check requires that the run's name be absent and that `listing=0`. The copy check requires exactly two diff lines, no `hide.insert(0,` and that the copy parses (XOD breaks this premise, as it should).
- **FG-NOHIDE**: the name is baked into the stub through printf `%s`. `.` in the regex only widens the match, which makes `marker=0` stricter.

## NITs

- NIT: When `res()` does not kill XZ-e (any mutant that drops the kills, or a `res()` crash such as O-1 or Z-5), the SIGSTOPped `sleep 300` lives forever, reparented to PID 1 in state T. The other new children exit after 300 s. I saw two of them from my O-1 and Z-5 lanes, at 19:30 and 12:52 elapsed (`stopped-leftovers.txt` in my scratch), and killed them by pid. The pristine path never leaves one. The same happens if the keeper exits after its SIGSTOP. A `SIGCONT` before `time.sleep(300)` ends, or a group kill after `kill "$zk"`, would bound it.
- NIT: `rt_lacks` requires the XOM listing file to exist, but the shell redirect in `rt_listing` creates that file before `ls` runs. So if `ls` fails inside the masked card, the file is left empty and the masked opt-in row still passes. MASK-NONE got a `listing=` status through J3; the XOM payload did not. This is as the card specifies, and a missing dir in a masked container is otherwise caught by MASK-NONE.
- NIT: The card asks for one commit per step plus one for J4. A fifth, title-only commit (f70cfbd7) brings the third two-run row's title to the card's text.
- NIT: The implementer's report cites `lanes/XOD.out` for its XOD row. Only `XOD.batchD.out` and `XOD.out.deleter` exist. My own XOD run stands in for it.

## Follow-ups

None. For the orchestrator, as the card's Notes say:
- ENF-TIMING-1's "NARROWED UNTIL ENF-ZOMBIE-1-F1" is closed by this card.
- The podman opt-in row is a real row again. It failed in none of my 28 lanes except XOD, whose mutant takes the mask away, and not in the fresh gate.
- The Z K zns row is still the most frequent known load row: 10 premise-shape failures in 28 loaded lanes.
