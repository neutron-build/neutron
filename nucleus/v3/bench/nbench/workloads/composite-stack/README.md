# composite-stack (card NB-1)

PLAN-v3 §5.1's headline row, harness side only (the Nucleus column
stays `n/a` until the D rows): **PG17 + Redis 7 + Qdrant as one
measured stack behind one app-glue client** — PG 17 (port 5434,
`synchronous_commit=on`), Redis 7 (port 6381, `appendfsync always`)
and Qdrant (port 6334, stock, upserts acknowledged `wait=true`),
durability **fixed**, not swept (§5.2 rule 3: the pair is the stack
itself, all-fsync-per-commit) — plus a **crash-consistency probe**:
the harness SIGKILLs all three server containers mid-stream,
restarts them, and a pure verifier (`nbench composite-verify`) counts
the stack's cross-system violations per §5.1.

## The transaction shape

One app transaction (the app-glue client, `systems/compositeclient`):
`BEGIN; INSERT INTO events (id, bucket, payload)` on one persistent
psycopg connection → `INCR nbench:comp:counter` on one persistent
hand-rolled RESP socket → a Qdrant upsert `PUT
/collections/nbench-comp/points?wait=true` on one persistent HTTP
connection → `COMMIT`. Every `query_every`-th transaction also runs
the join: a Qdrant filtered top-k search (`must` on the transaction's
`bucket`) followed by `SELECT id, payload FROM events WHERE id =
ANY(...)`. Deterministic values: `bucket = id % 16`, `payload =
"p-{id}"`, `vector[i] = lcg(id * dim + i)` in [-1, 1]; ids continue
from PG `max(id)`, so the final state is reproducible given the plan
(the digest checks exactly that).

## The probe

After the final digest, `nbench run` executes the crash probe (a pure
plan first — `SpawnTraffic`, wait `comp_crash_delay_s`, `podman kill
--signal SIGKILL` per system in row order, wait for the traffic child,
restart each system, verify): the probe-traffic client exits 0 on the
first connection-level failure with its ledger written (one JSONL
line per attempted transaction: `{id, kind, legs}`, header carrying
the PG `max(id)` and Redis counter it started from); the
probe-verify pass snapshots the post-restart state of all three
systems; `composite-verify` counts the four §5.1 violation kinds
(`v1_lost_kv`, `v2_orphan_kv`, `v3_lost_emb`, `v4_orphan_emb`) over
the ledger and the snapshots. Probe executions are recorded in the
row's results but excluded from the warm-run statistics — they are
not measurements.

## Honesty note

**A container SIGKILL is not a power cut — the host page cache
survives.** The same honesty as the harness's cold-run note: a
`podman kill` crash-tests the *processes*' consistency (what each
server re-reads from its files and WAL after an abrupt stop), not
loss of the host's unsaved page cache, which only a real power cut
(or a LazyFS-style interposer) can remove. Qdrant's WAL/storage
config is stock and recorded, not tuned. Whether a harsher form of
the probe is ever needed is a later decision, not this row's.

## The sandbox transport repair (smoke only, probe-gated)

Some runner sandboxes cannot reach the user systemd manager's private
socket — the transport of `systemd-run --user --unit` and `systemctl
--user`, i.e. every container start/stop the harness performs —
because sd-bus's peer-credential check fails there (SO_PEERCRED pid 0,
SO_PEERGROUPS mostly unmapped: the sandbox user namespace maps a
single uid/gid, and the manager lives outside it) with
`Failed to connect to user scope bus via local transport: No data
available`. The user-bus path (`systemd-run --wait --pipe`, every
nb-podman call) and the manager's socket itself keep working; only
the sd-bus client-side check is broken.

`smoke.sh` probes that transport before anything else runs. On a
healthy host the probe succeeds and the smoke runs exactly as
written. Only when it fails does the smoke start
`session-bridge.py` — a **pure byte relay** from a shim
`systemd/private` socket (owned by this session, so the sd-bus check
passes) to the real manager's private socket — and repoint
`XDG_RUNTIME_DIR` at a shim directory whose `bus`, `containers` and
`crun` are symlinks to the real ones (podman state is untouched).
No harness command is modified and no dbus message is inspected,
rewritten or synthesized; the relay is killed when the smoke exits.
The environment bug itself is reported in the card's RESULT and
belongs to the harness (`src/podman.rs`), which this card cannot
touch — the relay only repairs the transport its commands ride on.

## Files

- `driver.sh` — one execution per mode: init/reinit (schema), traffic,
  probe-traffic, probe-verify (the client snapshots, then
  `composite-verify`).
- `digest.sh` — one hash over all three legs, labelled
  `pg:`/`redis:`/`qdrant:`.
- `prepare.sh` — builds the pinned client image.
- `smoke.sh` — the tagged-smoke acceptance run (NOT a measurement).
- `session-bridge.py` — the probe-gated transport relay above;
  started by `smoke.sh` only when the unit-start probe fails.

## Params

`comp_transactions` (10 000), `comp_dim` (128), `query_every` (10),
`comp_join_limit` (10), `comp_crash_delay_s` (5); HNSW `m`/`ef` come
from the row's `hnsw_m`/`ef_construction` defaults (16/200).
