# Composite-stack crash-probe fixtures (card NB-1 Work 5)

Hand-written, minimal probe worlds for the verifier's unit tests:
one directory per violation kind plus an all-clean one. Every world
starts from the same header (`start_max_id: 100`, `start_counter:
10`) and runs two transactions (101, 102), so exactly one difference
per directory decides the counted kind.

| dir | ledger + snapshots | the one nonzero kind |
|---|---|---|
| `v1/` | txn 101 committed with its INCR acknowledged, txn 102 committed without a redis leg; the counter after restart is still 10 — the acknowledged INCR of 101 vanished | `v1_lost_kv = 1` |
| `v2/` | txn 101 committed; txn 102's INCR happened but its transaction was lost (no commit, no embedding) | `v2_orphan_kv = 1` |
| `v3/` | both transactions committed with qdrant legs; Qdrant lost 102's point | `v3_lost_emb = 1` |
| `v4/` | txn 101 committed; txn 102's embedding was written but its transaction never committed | `v4_orphan_emb = 1` |
| `clean/` | both transactions committed, every leg durable | all zero |

File shapes (the shapes the client's probe-verify snapshot mode and
the probe-traffic ledger write):

- `ledger.jsonl` — first line the header
  `{"start_max_id": 100, "start_counter": 10}`, then one line per
  attempted transaction
  `{"id": 101, "legs": {"insert": true, "redis": true, "qdrant": true, "commit": true}}`.
- `pg.json` — `{"ids": [...]}` (post-restart PG row ids).
- `redis.json` — `{"counter": N}` (post-restart counter; `null` means
  the key vanished).
- `qdrant.json` — `{"ids": [...]}` (post-restart Qdrant point ids).
