# Qdrant — the composite stack's vector leg

Serves row: `composite-stack` (card NB-1), the row's third system
(on REST port 6334, named explicitly by the row's driver and digest).

## Tuning and its sources

Stock configuration except port plumbing: a stock Qdrant serves REST
on 6333 (and gRPC on 6334), so this system's fixed REST port 6334 is
set through Qdrant's documented environment configuration
(qdrant.tech docs, "Configuration"), with gRPC moved to 6335:

| Setting | Value | Source |
|---|---|---|
| `QDRANT__SERVICE__HTTP_PORT` | 6334 | qdrant.tech "Configuration" — port plumbing only, so the stack coexists with the single-system rows on the host network |
| `QDRANT__SERVICE__GRPC_PORT` | 6335 | same; kept distinct from the REST slot |
| HNSW `m` | 16 (per collection, from the row's `hnsw_m` param) | Qdrant docs "HNSW" (default m=16) |
| HNSW `ef_construct` | 200 (per collection, from `ef_construction`) | card NB-1 Work 6 |
| distance | Euclid (per collection) | consistent with `../qdrant/`'s SIFT1M usage |
| payload index | `bucket` (integer) | Qdrant docs "Payload indexes" — the join query's `must` filter runs on it |
| upserts | `wait=true` (client-side, per upsert) | Qdrant REST docs; the acknowledgement is the stack's fixed durability story for the embedding leg (PLAN-v3 §5.2 rule 3) |
| WAL / storage config | image defaults (stock, recorded — not tuned) | the probe's honesty note: no Qdrant durability knob was tuned for the crash probe |

No variants: the row never sweeps this system's durability.

## Limits

`--memory 24g --cpus 16`, `--network host` (REST 6334), volume
`nbench-comp-qdrant-storage`.

## Image pin

Digest recorded by card B-0 on 2026-10-17 (copied byte-for-byte from
`../qdrant/image.txt`).

## Licence / benchmark-publication check

Qdrant: Apache-2.0. No benchmark-publication restriction; see
`../../LICENSES.md`.
