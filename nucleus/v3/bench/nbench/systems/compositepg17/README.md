# postgres 17 (official image) — the composite stack's SQL leg

Serves row: `composite-stack` (card NB-1), as the stack's first
system: the runner's `NB_CONTAINER`/`NB_PORT` point here, and the
row's driver names the other two systems' ports explicitly.

## Tuning and its sources

The same PostgreSQL documentation production guidance as
`../postgres17/` (same engine, same vendor docs, same settings):

| Setting | Value | Source |
|---|---|---|
| `shared_buffers` | 6 GB | PostgreSQL docs, §20.4 (25% of machine RAM; host: 38 GiB) |
| `max_wal_size` | 8 GB | PostgreSQL docs, §30.5 |
| `checkpoint_timeout` | 15 min | PostgreSQL docs, §30.5 |
| `port` | 5434 | PostgreSQL docs, §20.3; a separate port so the stack coexists with the single-system rows on the host network |
| `synchronous_commit` | **on (baked into base args)** | PostgreSQL docs, §20.5; card NB-1: the stack's durability is FIXED, not swept — the pair is the stack itself, all-fsync-per-commit (PLAN-v3 §5.2 rule 3) |
| everything else | image defaults | — |

No variants: the row never sweeps this system's durability.

## Limits (recorded into every results file)

`--memory 24g --cpus 16`, `--network host` (port 5434), volume
`nbench-comp-pg-data`.

## Image pin

Digest recorded by card B-0 on 2026-10-17 (copied byte-for-byte from
`../postgres17/image.txt`, which recorded it via `podman inspect
--format '{{index .RepoDigests 0}}'`).

## Licence / benchmark-publication check

PostgreSQL Licence (BSD-style, permissive). No clause restricts
publishing benchmarks; see `../../LICENSES.md`.
