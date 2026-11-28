# The composite-stack app-glue client container (card NB-1 Work 4)

Serves row: `composite-stack`.

## What it is

A pinned **python:3.12-slim** base (digest recorded 2026-11-27, the
same pin discipline as every `systems/*/image.txt`) plus exactly one
pinned pip set — `psycopg[binary]` 3.3.9 and `typing-extensions`
4.16.0 (psycopg requires it on Python < 3.13) — hashed with the
sha256 values PyPI published on 2026-11-27 (see `requirements.txt`),
then `app.py`. Build-time fetch only: pip runs at `podman build` time
from the hashed requirements (`prepare.sh`); at test time the
container talks to the three servers over the host network and
fetches nothing.

The client is the app glue and holds no harness policy: ports,
database, collection, counter key, transaction count, dimension, join
frequency and limit all arrive as arguments from the row's driver,
where the values are recorded into provenance. The RESP leg is
hand-rolled (inline commands, `:N`/`$`/`+OK` replies — no redis
client package); the vector leg is stdlib `http.client` on one
persistent connection; the SQL leg is psycopg on one persistent
connection with explicit `BEGIN`/`COMMIT`.

## Modes

- `init` — create the schema (PG table, Redis counter reset to 0,
  Qdrant collection with the HNSW parameters and the payload index on
  `bucket`), all values from the driver.
- `traffic` — the measured app transactions; writes the ledger
  (JSONL, one line per transaction: `{id, kind, legs}`) and prints the
  metrics JSON `{transactions, wall_s, ops_sec, p50_ms, p99_ms}` on
  stdout as its last line (the driver tees stdout into `NB_LOG`; the
  harness parses that line).
- `probe-traffic` — the same loop, but the first connection-level
  failure writes the ledger (with the partial transaction's legs) and
  exits 0: the crash is the signal, not an error. Non-connection
  errors still fail loudly.
- `probe-verify` — snapshots the post-restart state of all three
  systems next to the ledger (`pg.json`, `redis.json`, `qdrant.json`);
  computes nothing, the violation rules live in the harness's
  `composite-verify`.
- `version` — the client tool versions for `versions.txt`.

## Limits

`--network host` (the stack's ports are on the host network); no
volume of its own — the driver bind-mounts the row's work directory
at `/out` for the ledger and the probe snapshots.

## Licence / benchmark-publication check

python:3.12-slim: PSF Licence (CPython). psycopg 3.3.9: LGPL-3.0 —
run unmodified and standalone inside a container, the same reasoning
as sysbench's GPL row in `../../LICENSES.md`. typing-extensions:
PSF Licence. No benchmark-publication restriction; see
`../../LICENSES.md`.
