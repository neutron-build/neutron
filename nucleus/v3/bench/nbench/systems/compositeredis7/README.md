# Redis 7.x (redis-server official image) — the composite stack's KV leg

Serves row: `composite-stack` (card NB-1), the row's second system
(on port 6381, named explicitly by the row's driver and digest).

## Tuning and its sources

The same redis.io documentation guidance as `../redis7/` (same
configuration surface, same vendor docs):

| Setting | Value | Source |
|---|---|---|
| `appendonly` | yes | redis.io "Persistence" |
| `appendfsync` | **always (baked into base args)** | redis.io "Persistence"; card NB-1: the stack's durability is FIXED, not swept — the pair is the stack itself, all-fsync-per-commit (PLAN-v3 §5.2 rule 3) |
| `save` | "" | redis.io "Snapshotting": `save ""` disables RDB |
| `maxmemory` | 6gb | redis.io "Memory management" |
| `maxmemory-policy` | noeviction | redis.io default, stated for provenance |
| port | 6381 | a separate port so the stack coexists with the single-system rows on the host network |

No variants: the row never sweeps this system's durability.

## Limits

`--memory 12g --cpus 16`, `--network host` (port 6381), volume
`nbench-comp-redis-data`.

## Image pin

Digest recorded by card B-0 on 2026-10-17 (copied byte-for-byte from
`../redis7/image.txt`).

## Licence / benchmark-publication check

Redis 7.x is dual-licensed RSALv2 / SSPLv1. Neither licence restricts
*publishing benchmark results*; see `../../LICENSES.md`.
