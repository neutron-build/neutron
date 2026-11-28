Card: NB-1
Class: bench
Card-gate: S
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: S
Gate-model: zai-coding-plan/glm-5.4 (max)
Gate-session: opencode review sub-agent ses_dde1ae9ecffesjjxMsJuUGCj1G, T3 thread 45584af2-e651-490e-862c-3402320cffa3 (fresh S gate: wrote none of the code, the card, the rebase or the worker's RESULT)
Date: 2026-11-28
Gate-exit: GATE EXIT=0
Commit: 62492fb7c0d4685fbb8000534c12f5a070221496
Mutants: AUX-SYSTEM-UNSTARTED (initial Start loop) -> caught: rows::tests::composite_plan_starts_every_system_and_ends_with_the_probe, 179/2 | AUX-SYSTEM-UNSTARTED (per-series Start loop) -> caught: the same test and rows::tests::every_row_starts_exactly_its_own_systems, 179/2 | PROBE-STEP-DROPPED -> caught: the same composite plan test, 180/1 | PROBE-BEFORE-DIGEST -> caught: the same composite plan test, 180/1 | KILL-GRACEFUL -> caught: runner::tests::probe_plan_kills_and_restarts_every_system_in_row_order, 180/1 | RESTART-DROPPED -> caught: the same probe_plan test, 180/1 | PROBE-IN-STATS (in record_execution) -> caught: runner::tests::probe_verify_executions_group_apart_from_warm_runs, 180/1 | PROBE-IN-STATS (at the call site in run_row) -> UNCAUGHT by cargo test (181/181), caught by the Host smoke on the mutant's extract: exit 1, "SMOKE FAIL: no probe execution with a violations number" | V-KIND-DROPPED (v1, v2, v3, v4, one run each) -> caught: that kind's verify fixture test, 178/3, 179/2, 179/2, 179/2 | V-TOLERANT -> caught: verify::tests::v4_orphan_emb_fixture_counts_only_orphan_embeddings, 179/2 | REPORT-PROBE-HIDDEN -> caught: report::tests::probe_execution_prints_violations_kinds_and_honesty_note, 180/1 | DIGEST-LEG-MISSING -> inspection only, as the card states
Followups: NB-1-F1, NB-1-F2

## Verdict in brief

**MERGE-WITH-FOLLOWUPS** on `62492fb7c0d4685fbb8000534c12f5a070221496`, the
tip after the rebase onto scaffold `fe8418ffccdb6443263bd98f77b70f266fbffc37`
(seven commits; the last, `62492fb7`, is the rebase). Work 1–10 is delivered:
three digest-pinned systems behind one client, the multi-system `plan()`, the
crash probe and its pure verifier, the parser, the report and the docs, and no
relay. The fresh gate is `GATE EXIT=0`. The 11 earlier rows' plans, and the
rows and systems of NB-2 and NB-3, are what the scaffold has. Every card
mutant is caught (one form by the Host smoke rather than `cargo test`;
`DIGEST-LEG-MISSING` is inspection only, as the card says). The Host smoke
exits 0 on a fresh clone, and in that run the crash really landed mid-stream.

Two gaps are real. They are for later cards, not a rework, because nothing
this card publishes depends on them: every run here is `--tag smoke`, and
both must close before the composite row runs outside that tag.

- **F1. The probe cannot tell a mid-stream crash from a kill of idle
  servers.** `run_probe` sleeps and kills without looking at the traffic
  child, and both outcomes print the same `crash probe: N violations` line.
  At the card's own smoke size the kill misses the traffic on a quiet host:
  the worker's recorded probe ran its 200 transactions in 0.34 s and is all
  zeros. This gate's probe was mid-stream under a host load of 16–26; on a
  quiet host the same 200 transactions take 0.34 s.
- **F2. The card's kv kinds hide a lost increment behind an orphan.** Work 5
  defines `v1_lost_kv` as `max(0, committed_with_redis − Δcounter)`, and
  Δcounter counts uncommitted transactions' increments too. With one in-flight
  transaction that has passed its INCR (this gate's second real probe), a
  Redis that lost one acknowledged increment reports `v1=0, v2=0`: fewer
  violations than a consistent stack. `verify.rs` is faithful to the card;
  the formula is the card's, so it needs an Opus decision first.

## Gate run (fresh, on the tip)

GATE-PROMPT step 1: the scaffold's own `fresh-gate.sh`, extracted through a
shallow `--no-local` clone of `nucleus/v3-scaffold` (scaffold id
`fe8418ffccdb6443263bd98f77b70f266fbffc37`; `fresh-gate.sh` sha256
`40a5b232a5ac2c0cd1629ab6f7aa24396e1a6379d36db536a96a84ba35404899`,
`git-env.sh` `8a784782b42b094ff82e5ad1b497feadab49e2a2f05328d765ae5eca0b073977`),
run at once under `systemd-run --user --scope --quiet -p CPUWeight=10000 --`
with `CARGO_TARGET_DIR=~/.cache/nv3-target/gate-NB-1`. The scope worked; no
plain fallback was needed. Host load1 was about 60 when it started.
11:26:35Z to 11:46:48Z.

```
fresh-gate: commit 62492fb7c0d4685fbb8000534c12f5a070221496
fresh-gate: base fe8418ffccdb6443263bd98f77b70f266fbffc37
fresh-gate: checks passed (5069 files hashed in 4.05 s)
fresh-gate: 2 file(s) matched through their eol conversion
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

The literal last line was `GATE EXIT=0`; stderr was empty (0 bytes); the
wrapper's exit status was 0. The test step ran 77 binaries: 1009 passed,
0 failed, 1 ignored (a pre-existing `#[ignore]`); nbench's own binary reports
181 passed.

**No known load or zombie row (FAST-TRACK §3) ran.** The diff touches no
`scripts/` or `tools/` file, so ENF-FASTGATE-1's rule skipped the enforcement
step, which is where those rows live. Nothing failed, so there was no row to
record verbatim and nothing to re-run. The scaffold extract was removed
afterwards.

## Host smoke (GATE-PROMPT "Host smoke")

Run plainly in this gate's own shell, from the root of a fresh
`git clone --no-local` of the pinned commit (shallow, single-branch
`card/v3-NB-1`; HEAD `62492fb7c0d4685fbb8000534c12f5a070221496`, tree
`6997508df184bf56700847b313f69aa1d88f28c0`; no hooks, filters or replace
refs; `git status --short --ignored` empty before the run), never the
worker's worktree. The only environment change is `PATH` gaining
`~/.cargo/bin`, because this tool shell has no cargo and `smoke.sh` calls
`cargo build`. No nbench container or unit was live before the run, so the
smoke's `cleanup` stopped nothing of another lane's.

| Line | Exit | Last line |
|---|---|---|
| `cd nucleus/v3/bench/nbench && bash workloads/composite-stack/smoke.sh` | 0 | `COMPOSITE SMOKE OK (client build 2s, run wall 38s — smoke, not a measurement)` |

57 s wall. Last lines (long paths shortened with `…`):

```
--- cleanup any previous nbench servers
--- build the client image (first build and pulls before the clock)
client image ready in 2s (log: …/work/2026-11-28/composite-stack-smoke/prepare.log)
--- run the tiny row (one cold + one warm pass, one crash probe)
=== nbench run composite-stack (tag smoke)
RECORDED initial digest for …/workloads/composite-stack/expected/init-smoke.txt -> init-smoke.txt
RECORDED initial digest for …/workloads/composite-stack/expected/final-smoke.txt -> final-smoke.txt
results: …/results/smoke/2026-11-28/composite-stack.smoke.json
report:  …/results/smoke/2026-11-28/REPORT.md
--- generate the report
…/results/smoke/2026-11-28/REPORT.md
COMPOSITE SMOKE OK (client build 2s, run wall 38s — smoke, not a measurement)
```

The row's report section (REPORT.md:26-42; the table's numbers are smoke and
are copied only to show the shape):

```
### composite-stack — compositepg17,compositeredis7,compositeqdrant

PG17 + Redis 7 + Qdrant as one stack behind the app-glue client (all-fsync-per-commit), one crash-consistency probe

Status: ok

Anomalies:

- load1 25.85 exceeded 16 (host cpus) at row end (provenance.load_at_end)

| config | run | ops_sec | p50_ms | p99_ms | Nucleus ratio | label |
|  | cold | 70.1 | 13.2 | 33.1 | n/a | n/a |
|  | warm (n=1) | 62.2 [62.2, 62.2] | 11.8 [11.8, 11.8] | 30.6 [30.6, 30.6] | n/a | n/a |
- crash probe: 0 violations (v1_lost_kv=0, v2_orphan_kv=0, v3_lost_emb=0, v4_orphan_emb=0), probe_transactions=181
- ops complexity: systems=3
- honesty: a container SIGKILL is not a power cut — the host page cache survives; Qdrant's WAL config is stock and recorded, not tuned
```

**The crash-probe result, checked against its own evidence.** The probe line
reports `0 violations` over 181 probe transactions, and it carries the
statement the card and the brief require: a container SIGKILL is not a power
cut. In this run the kill was mid-stream. `probe-traffic-0.ledger.jsonl` has
181 transaction lines of the 200 asked (ids 401–581): 180 complete, and the
last, 581, with every leg false. `probe-traffic-0.log` reads:

```
probe-traffic: connection failure at transaction 581 (OperationalError: consuming input failed: server closed the connection unexpectedly
	This probably means the server terminated abnormally
	before or while processing the request.); ledger written, exiting 0
```

The snapshots agree (PG 180 ids 401–580, counter 580, Qdrant 180 ids) and
`composite-verify` counted from them. Nothing acknowledged was lost, and the
interrupted transaction had acknowledged nothing, so all four kinds are 0.

**Why that was luck, not design (follow-up F1).** The traffic ran at 62–70
ops/s while the host carried a load1 of 16–26. The worker's recorded pass
(`composite-run.json`) ran the same 200 transactions in 0.34 s (594 ops/s);
its probe line from that day is all zeros with
`probe_transactions=200`: the comment at parse.rs:1162-1164 says the crash
landed after the traffic had fully committed. The runner never checks.

**Two more real probes**, from the two extra runs below (outside the card's
Acceptance; both `--tag smoke`):

- On the call-site `PROBE-IN-STATS` mutant's extract: 152 ledger lines, the
  last (id 552) with `insert`, `redis` and `qdrant` true and `commit` false,
  so the kill landed between the upsert and the COMMIT. The verifier printed
  `2 violations (v1_lost_kv=0, v2_orphan_kv=1, v3_lost_emb=0,
  v4_orphan_emb=1) over 152 probe transactions` (PG 151 ids, counter 552,
  Qdrant 152 ids). Those are the card's expected orphan kinds, with nothing
  lost.
- A second run of the same `nbench run` command in the smoke clone: 140 lines,
  all complete; the kill hit the join query of a committed transaction
  (id 540), so 0.

One single-threaded client and one kill put at most one transaction in
flight, so a mid-stream probe legitimately reports 0 (two of three here). The
ledger's last line, not the violations count, is what shows a probe was real.

Checked beyond the exit code:

- `"voided": false`; the warm group holds one run with `ops_sec`, `p50_ms`
  and `p99_ms` only, so the probe's metrics are not among the warm statistics;
  `"probe": {"mode": "probe-verify", "traffic_exit": 0, …}`.
- Both digests reproduce from the three labelled legs. Init `fe783444…` is
  sha256 of `pg:0|0`, `redis:0`, `qdrant:"points_count":0`; final
  `25aa7d1f…` is sha256 of `pg:400|80200`, `redis:400`,
  `qdrant:"points_count":400`, which is cold and warm passes of 200
  transactions each after the reinit. A fresh clone has no expectation, so
  the first run recorded both. The second run matched both (strict: a
  mismatch voids the row; B-0's evidence shape prints `expected` only on a
  mismatch), so the final state is reproducible, as Work 6 claims.
- Provenance carries all three image pins, a per-system list (ports
  5434/6381/6334, volumes, memory, cpus), `versions` (PostgreSQL 17.11, Redis
  7.4.11, qdrant 1.19.2, python 3.12.15 / psycopg 3.3.9),
  `nbench_build: debug`, and the load anomaly.
- The clone stayed git-clean; only the gitignored `Cargo.lock`, `target/`,
  `results/smoke/`, `work/` and `workloads/composite-stack/expected/` were
  written.
- `nbench cleanup` ran afterwards: no nbench container and no `nbench-*` user
  unit was left behind (the host's only container is the unrelated
  8-month-old `alpine`). The three `nbench-comp-*` volumes existed before
  this gate and were left in place.

Smoke, not a measurement (§7.7.3 item 5).

## Rebase correctness: the plan comparison

`plan()` was dumped for every row on the scaffold and on the tip. Each dump
came from a fresh `git archive | tar -x -m` extract of the honest clone, with
a scratch test appended to that extract's `rows.rs` (never to a clone or the
worktree), under four `Params`: default; smoke (`runs=1 cold_runs=1
warmup_runs=0`); zero runs; and a wider sweep (more clients, modes,
workloads, threads, fsync modes, pipelines and ef values).

- The scaffold has 11 rows; the tip has those 11 and `composite-stack`. No
  row was lost, and the relative order of the 11 is unchanged (the new row
  sits before the NB-3 rows).
- **4 × 11 = 44 plans, 1908 steps on the scaffold: identical on the tip.**
  The only textual difference is that each `Start` now names its system, and
  for every `Start` among those 1908 steps that name is the row's own system
  (asserted per step, before the comparison).
- Step counts per row, equal in every config (default / smoke / wide / zero):
  `oltp-pgbench-pg17` 64/34/58/28; `oltp-sysbench-pg17` 64/34/112/28;
  `oltp-ycsb-pg17` 184/94/166/76; `kv-memtier-valkey8` 44/24/76/20;
  `kv-memtier-redis7` 44/24/76/20; `vector-sift1m-qdrant` 44/19/46/14;
  `vector-sift1m-pgvector` 44/19/46/14; `embedded-sqlite-speedtest1`
  11/6/10/5; `oltp-sysbench-mysql84` 64/34/112/28; `kv-memtier-dragonfly`
  24/14/40/12; `embedded-duckdb-tpch1` 11/6/10/5.
- Every `RowDef` field other than the system field (parser, description,
  metrics, strict-init, strict-final, reinit) and each row's default sweep
  with its variants are identical for all 11, NB-2's `oltp-ycsb-pg17` and
  NB-3's `oltp-sysbench-mysql84`, `kv-memtier-dragonfly` and
  `embedded-duckdb-tpch1` included.
- All nine earlier `SystemDef`s are identical (`postgres17`, `pgvector17`,
  `valkey8`, `redis7`, `qdrant`, `sqlite`, `mysql84`, `dragonfly`, `duckdb`);
  the tip adds the three composite ones.
- No NB-2 or NB-3 file is in the diff, so their workload and system scripts
  are untouched. The rebase commit `62492fb7` on its own changes `rows.rs`
  only (17 insertions, 13 deletions): the four merged rows to the `systems`
  shape, their `probe: false`, and one test assertion.
- The new row's plan in the default config has 19 steps: three Starts, init,
  init digest, three Starts, reinit, init digest, cold, warmup, five runs,
  final digest, `CrashProbe`. `CrashProbe` is the last step in all four
  configs and directly follows the final digest.
- `cargo test -q -p nbench` on a fresh extract: 181 passed, 0 failed,
  0 ignored. The worker's RESULT, written before the rebase, says 156.

## Mutation evidence

Tier M: the card's mutants, with `PROBE-IN-STATS` applied at each of the two
places that decide where a probe execution lands. Each in its own fresh
`git archive | tar -x -m` extract of the pinned commit, on a copy of the
pristine target with nbench's artifacts deleted, running only nbench's one
test binary (the crate has no lib and no dependency). Every mutant's diff was
saved (2 to 6 changed lines), every test binary was rebuilt after its
mutation, and no run aborted. Nothing ran in the worker's worktree.

| Mutant | Applied to | Result |
|---|---|---|
| AUX-SYSTEM-UNSTARTED (initial loop) | rows.rs `plan()`, first system only | caught: `composite_plan_starts_every_system_and_ends_with_the_probe`, left `["compositepg17"]`, right all three; also `every_row_starts_exactly_its_own_systems` (4 vs 6), 179/2 |
| AUX-SYSTEM-UNSTARTED (per-series loop) | rows.rs `plan()`, restarts first system only | caught: the same two tests, `initial + per-series restarts, all systems` (4 vs 6), 179/2 |
| PROBE-STEP-DROPPED | rows.rs `if row.probe && false` | caught: the composite plan test, `one probe, last`, left `[]`, right `[17]`, 180/1 |
| PROBE-BEFORE-DIGEST | rows.rs, probe block moved before the final digest | caught: the same test and assertion, left `[17]`, right `[18]`, 180/1 |
| KILL-GRACEFUL | runner.rs `probe_plan`, signal `SIGTERM` | caught: `probe_plan_kills_and_restarts_every_system_in_row_order`, `one SIGKILL per system, in row order`, 180/1 |
| RESTART-DROPPED | runner.rs `probe_plan`, first system's restart skipped | caught: the same test, `one restart per system`, left two systems, right three, 180/1 |
| PROBE-IN-STATS (grouping) | runner.rs `record_execution`, mode forced to `"run"` | caught: `probe_verify_executions_group_apart_from_warm_runs`, `two groups`, left 1, right 2, 180/1 |
| PROBE-IN-STATS (call site) | runner.rs `run_row`, probe recorded as `"run"` | **UNCAUGHT by `cargo test`** (181/181); **caught by the Host smoke** on the mutant's extract: exit 1, `SMOKE FAIL: no probe execution with a violations number` |
| V-KIND-DROPPED (v1) | verify.rs, `v1_lost_kv: 0` | caught: `v1_lost_kv_fixture_counts_only_lost_increments` (0 vs 1), and two more, 178/3 |
| V-KIND-DROPPED (v2) | verify.rs, `v2_orphan_kv: 0` | caught: `v2_orphan_kv_fixture_counts_only_orphan_increments` (0 vs 1), and one more, 179/2 |
| V-KIND-DROPPED (v3) | verify.rs, `v3_lost_emb: 0` | caught: `v3_lost_emb_fixture_counts_only_lost_embeddings` (0 vs 1), and `v3_requires_all_three_conditions`, 179/2 |
| V-KIND-DROPPED (v4) | verify.rs, `v4_orphan_emb: 0` | caught: `v4_orphan_emb_fixture_counts_only_orphan_embeddings` (0 vs 1), and one more, 179/2 |
| V-TOLERANT | verify.rs, orphans never counted | caught: the v4 fixture test (0 vs 1), and one more, 179/2 |
| REPORT-PROBE-HIDDEN | report.rs `probe_lines` never finds a violations number | caught: `probe_execution_prints_violations_kinds_and_honesty_note`, `the violations line`, 180/1 |
| DIGEST-LEG-MISSING | digest.sh | inspection only, as the card states: digest.sh:27-36 hashes exactly three labelled legs, and both digests above were reproduced from those lines |

The call-site form of `PROBE-IN-STATS` is the one that matters. With `"run"`
there, the probe's verify execution joins the warm group: on the real row the
report printed `warm (n=2)` and the warm metrics carried `violations`. The
named test does not see it, because it exercises `record_execution` and not
the literal at the call site. The Host smoke does, because the results JSON
then has `"probe": null`. So the named mutant is caught in both forms.

Not a realization of the card's mutant, listed for transparency: changing the
warm-run filter in `run_row` to `*m != "cold"` (B-0's line) also passes
`cargo test` (181/181). `find` returns the first such group, which is `init`,
not the probe. See NIT N6.

So every card mutant is caught except where the card says it cannot be:
`DIGEST-LEG-MISSING`, inspection only.

## Relay containment check (ruling-NB-containment; GATE-PROMPT "Host smoke")

- A marker search over every tracked file of the scaffold tree and of the
  tip tree (`systemd-run`, `systemctl`, `systemd/private`, `session-bridge`,
  `BRIDGE_PID`, `DBUS_SESSION`, `XDG_RUNTIME_DIR`, `AF_UNIX`, `dbus`,
  `org.freedesktop`, `busctl`, `StartTransientUnit`, and more) finds 179
  lines in each, and **no line is new on the tip**. The nbench hits are all
  older than this card: `bin/nb-podman`; `src/podman.rs` (17 lines),
  `src/host.rs` (4), `src/main.rs` (2: B-0's podman exec and a comment), one
  comment in `src/rows.rs`; the `nbench` README; the runtime note inside the
  recorded `results/2026-10-*` files; and two earlier workloads' scripts
  (`embedded-duckdb-tpch1/driver.sh`, `vector-sift1m-qdrant/reproduce.sh`).
- A wider search of the 47 changed files for socket, exec and namespace APIs
  finds only prose, the scripts' `nb-podman exec` lines, `app.py`'s
  `http.client.HTTPConnection` to Qdrant, the `std::os::unix` import in a
  parse.rs test module (NB-2's, outside this diff), and the pre-existing
  `Command::new("systemd-run")` at `main.rs:974` (B-0's podman exec), which
  this diff does not touch.
- **No new code calls `systemd-run` or `systemctl`.** `run_probe`'s kill goes
  through `podman::podman(["kill", "--signal", signal, container])`, the
  approved wrapper, and the scripts reach podman only through `nb-podman`:
  driver.sh at four sites (`client()`, which serves init, traffic,
  probe-traffic and probe-verify, and three version commands), digest.sh
  twice, prepare.sh's build. `smoke.sh` runs `cargo build`, `mkdir`,
  `nbench cleanup|run|report`, `date` and `grep`, and exports only
  `NBENCH_ROOT` and `PATH`. Nothing opens a bus socket: `app.py` makes TCP
  connections only.
- `workloads/composite-stack/session-bridge.py` is **absent from the tip
  tree**. On the branch, `0c1dba85` added it and `ed9119bf` removes it, which
  is the deletion the card's Work 10 (`git rm`) and the ruling ask. What is
  left of `smoke.sh` is the plain build, cleanup, run, report and assert flow.
- The worker's worktree holds ignored `work/` (including two old
  `session-bridge.py` copies), `results/smoke/` and `expected/`. All are
  untracked and ignored; none is in the tip tree; this gate used none of them.

## The two follow-ups

Both need QUEUE rows before `merge-card.sh` will merge: enforce-lib.sh:337-343
refuses a MERGE-WITH-FOLLOWUPS verdict whose ids are not entries.

**NB-1-F1 (bench, harness code): make the crash probe prove it crashed
mid-stream.** `run_probe` (runner.rs:804) waits `comp_crash_delay_s` and kills
the stack without looking at the probe-traffic child, and a kill that lands
after the traffic finished prints the same `crash probe: N violations` line
as a real one. The card's Goal and Work 3 say mid-stream; nothing enforces or
records it. The card's own smoke size (200 transactions, 3 s) misses on a
quiet host: the worker's recorded probe is all zeros with
`probe_transactions=200`, while this gate's three probes were mid-stream
under a host load of 16–26. Before the first run outside `--tag smoke`: call
`try_wait()` on the traffic child before the first `Kill` and fail the row
(or void the probe) when it has already exited; record in the results whether
traffic was in flight and, if so, the interrupted transaction's id and legs;
size the probe's traffic so the kill always lands inside it (the kill ends
it, so it needs no fixed count) and make the smoke assert that; replace or
label the all-zero probe fixture; add the unit test and a mutant for the
guard. At the default size (10 000 transactions, 5 s) the probe should be
mid-stream on this host: at the recorded 594 ops/s, 10 000 transactions take
about 17 s.

**NB-1-F2 (bench, card text; an Opus decision first): the kv kinds hide a
lost increment behind an orphan.** Work 5 defines `v1_lost_kv` as
`max(0, committed_with_redis − Δcounter)` and `v2_orphan_kv` as
`max(0, Δcounter − committed_with_redis)`, and Δcounter counts persisted
increments from committed and uncommitted transactions alike. When the kill
finds one transaction that has passed its INCR and not committed (this
gate's second real probe had exactly that shape), a Redis that lost one
acknowledged increment gives Δcounter = committed_with_redis. Shown on the
built `composite-verify` with hand-written worlds (start counter 10;
transactions 101 and 102 committed with their INCRs acknowledged; PG holds
101 and 102):

| World | Transaction 103 | Counter after | The verifier's kv and v4 kinds | What happened |
|---|---|---|---|---|
| A | absent | 11 | `v1=1, v2=0, v4=0` | one acknowledged INCR lost, counted |
| B | past its INCR and upsert, uncommitted | 12 | `v1=0, v2=0, v4=1` | **the same lost increment, hidden** |
| C | past its INCR and upsert, uncommitted | 13 | `v1=0, v2=1, v4=1` | nothing lost |
| D | past its INCR and upsert, uncommitted | 11 | `v1=1, v2=0, v4=1` | two lost, one counted |
| E | stopped before its INCR | 11 | `v1=1, v2=0, v4=0` | one lost, counted |

(`v3_lost_emb` is 0 in all five.) World B has lost an acknowledged increment
and reports fewer violations (1) than the consistent world C (2). The
fixture for v1 has no in-flight transaction, so the tests cannot see it.
verify.rs is faithful to the card, so this is the card's formula and not the
worker's code. It needs an Opus
ruling and a card-text change (for example, record each INCR's reply in the
ledger, or derive the lost count from the ledger and the final counter
instead of one difference), then verify.rs, a fixture with an in-flight
transaction, and a mutant. Close before any number from this probe decides
anything.

## Scope

`git diff fe8418ff… 62492fb7… --stat` (the scaffold tree to the tip tree, the
same as `nucleus/v3-scaffold...HEAD`, whose merge base is `fe8418ff…`): 47
files, +3053/−71, all under `bench/nbench/` and all inside Touch only:

- modified: `src/rows.rs`, `src/runner.rs`, `src/params.rs`, `src/parse.rs`,
  `src/report.rs`, `src/main.rs`, `LICENSES.md`, `README.md`;
- added: `src/verify.rs`; `src/fixtures/` (23 files: 21 under `composite/`
  and the two recorded lines); `systems/compositeclient/` (4),
  `systems/compositepg17/` (2), `systems/compositeredis7/` (2),
  `systems/compositeqdrant/` (2); `workloads/composite-stack/` (5).

Eight modified and 39 added, all mode 100644: no deletion, no rename, no mode
change. Nothing under `docs/`, `scripts/`, `tools/`, `cards/`, `verdicts/`,
`CORE_PATHS` or any `Cargo.toml`. The 48th file is this verdict.

## Correctness review (the rest)

- `rows.rs`: `systems` lists; `Step::Start { system, variant }`; `probe`;
  `CrashProbe`, emitted only when `row.probe`; three `SystemDef`s with the
  durability settings baked in and `variants: &[]`; the `port()` arms.
- `runner.rs`: `run_row` resolves every system of the row and its pin up
  front, stops all of them before and after the plan, and a `Start` starts
  exactly the system it names. `driver_invocation` is `exec_driver`'s body
  split out; its env contract is unchanged, and `NB_P_*` comes from
  `to_pairs()`, so the five new params reach the driver. `probe_plan` is pure
  and `run_probe` interprets it. A `Restart` is `start_system`, which stops
  and removes the killed container first and then waits for readiness. The
  warm statistics select `*m == "run" && s == series`; the probe is recorded
  under `"probe-verify"`, so it cannot join them.
- `verify.rs`: pure, and it implements the card's four kinds literally (each
  hand-checked against its fixture world). The above-start filter is the
  verifier's own. A null counter counts as 0, so a vanished key is lost
  increments. A malformed line is an error, never a zero. The quadratic
  `contains` is fine at 10 000 transactions.
- `parse.rs`: `parse_composite` takes the last JSON-object line that yields a
  known metric; absent fields are omitted; no JSON line at all is an error.
- `report.rs`: the probe block prints only when the results hold a probe with
  a violations number; a row without one prints exactly as before.
- `main.rs`: `composite-verify` is wired like the vec-* helpers.
- `app.py`: TCP only (psycopg, one RESP socket, one `http.client` connection);
  it writes under `/out` only; no unix socket, no subprocess, no fetch at run
  time. In probe mode a connection failure writes the partial transaction's
  legs and exits 0; in measured mode it exits 1. The ledger is flushed per
  line.
- Shell: `set -euo pipefail` throughout; `client()` keeps the
  `2>&1 | tee "$NB_LOG"` contract under `pipefail`; a failing version command
  aborts init; `probe-verify` is one documented path (the client's snapshot,
  then `composite-verify`).
- Code rules: no `unsafe`; all 26 `unwrap`/`expect`/`panic!` in the added
  Rust lines are inside `#[cfg(test)]` and none is in production code (clippy
  denies them and passed); pub items are documented; the crate stays
  std-only.

## Pins and licences

- `systems/composite{pg17,redis7,qdrant}/image.txt` are byte-identical to
  `systems/{postgres17,redis7,qdrant}/image.txt` (file sha256 `67cfcfcc…`,
  `d1a99224…`, `4ba807ed…`), and all three pinned references resolve in the
  local store with those digests.
- `requirements.txt`: each `--hash` equals the sha256 PyPI publishes for that
  file, `psycopg-3.3.9-py3-none-any.whl`,
  `psycopg_binary-3.3.9-cp312-cp312-manylinux2014_x86_64…whl` (both uploaded
  2026-11-12) and `typing_extensions-4.16.0-py3-none-any.whl`; none is
  yanked. The base pin equals the RepoDigest of the `python:3.12-slim` in the
  local store.
- The smoke's image build reused cached layers (`nbench-compclient:local`
  `ca334c9b96ac`, built by the worker's earlier run), so
  `pip --require-hashes` did not run again here; the PyPI check above stands
  in for it. The container reported `psycopg 3.3.9` in `versions.txt`.
- `LICENSES.md` gains the python (PSF) and the psycopg (LGPL-3.0, an
  unmodified standalone tool in a container) and typing-extensions (PSF)
  rows. The three system READMEs name the licences of PostgreSQL, Redis 7.x
  and Qdrant. None restricts publishing benchmark results.

## Acceptance re-run (fresh extract)

- `cd nucleus/v3 && cargo test -q -p nbench`: 181 passed, 0 failed,
  0 ignored.
- Acceptance line 2, each script on its own: `bash -n` on driver.sh,
  digest.sh, prepare.sh and smoke.sh exits 0 each; `shellcheck -S warning`
  (0.10.0) on each exits 0. `python3 -m py_compile app.py`: ok.
- `bash scripts/gate.sh`: the fresh-gate run above.

## Notes

- NIT N1: Acceptance line 2 as written (`bash -n a b c d`) parses only the
  first file. With a syntax error planted in a scratch copy of digest.sh the
  literal form still exits 0, while `bash -n digest.sh` exits 2. All four
  pass individually, so a NIT.
- NIT N2: card text, and a judgment call the RESULT does not list. Work 1
  gives `compositeqdrant` "port 6334 … stock, no args", but a stock Qdrant
  serves REST on 6333 (6334 is gRPC). The worker put REST on 6334 through the
  documented env config (`QDRANT__SERVICE__HTTP_PORT`, gRPC moved to 6335),
  with no args, and documented it in rows.rs and the system README.
- NIT N3: Qdrant's WAL config is called "recorded" (the honesty line in
  report.rs, workload README:53, the system README), but the results JSON has
  no such field; it records name, port, volume, memory and cpus. The config
  is stock and fixed by the image pin. Same as NB-2's N11.
- NIT N4: `systems/compositeclient/README.md:40-41` names the snapshots
  `pg.json`, `redis.json`, `qdrant.json`; the driver writes and reads
  `probe-pg.json`, `probe-redis.json`, `probe-qdrant.json`.
- NIT N5: `report.rs` `probe_lines` prints a missing kind as `=0`
  (`unwrap_or(0.0)`), against the card's "absent fields are omitted, never
  invented". Unreachable today, because the verifier always writes all six.
- NIT N6: the warm-run filter in `run_row` (B-0's line) has no test on the
  real path; the named `PROBE-IN-STATS` test restates the filter locally.
  The call-site literal is covered by the Host smoke instead.
- NIT N7: `run_probe`'s error paths return through `?` without stopping the
  traffic child or the stack, as every other step's `?` in `run_row` does;
  the child ends by itself once it finishes its count. If the client cannot
  connect before the kill (a slow container start under load), its connect
  calls sit outside the crash-exit-0 path and the row fails with an opaque
  `probe-traffic` driver error. Loud, not silent.
- NIT N8: the card's Open point 4 expects `v2_orphan_kv` and `v4_orphan_emb`
  to be nonzero. With one single-threaded client and one kill, at most one
  transaction is in flight, so violations are 0, 1 or 2, and they were 0 in
  two of this gate's three real probes. A later card that wants a dependable
  orphan count needs several clients or several kills. That is a design
  decision, not this card's.
- NIT N9: B-0's wrapper (outside this card): a failed
  `systemd-run --user --wait` call leaves a failed transient `run-*.service`
  unit. This gate's three real-row runs added 25 (239 to 264). None is
  active.
- NIT N10: the all-zero `composite-probe.json` is a vacuous probe (F1). The
  fixture README and the test comment say so honestly; the line pins a shape
  and is not evidence of consistency.

## On the worker's RESULT

- It was written at `4c5192d7`, before the rebase: 156 tests there, 181 on
  the tip. Its mutant table (nine named mutants caught and
  `DIGEST-LEG-MISSING` by inspection), its pins and its account of the
  deletion agree with what this gate measured.
- Judgment call 1 (`git rm` refused by the runner's permission layer; perl
  unlink plus `git add -A <dir>`): the end state is the same deletion.
- Judgment call 2 (the workload README's relay section removed with the
  code): right; the README now says the Host smoke is the gate's.
- Not disclosed: the only real probe the worker recorded was vacuous, the
  crash having landed after the traffic fully committed, although the test
  comment says so. The card's Open point 4 says the orphan kinds are expected
  to be nonzero, so an all-zero line was a discrepancy to report under
  "judgment calls". It is F1's evidence, and it changes nothing published
  here.
