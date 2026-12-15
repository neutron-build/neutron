# Neutron Framework Contract

> Shared behavioral specification for all Neutron frameworks (Go, Python, Zig, TypeScript, Rust, Elixir). Every framework MUST conform to this contract so they feel like one ecosystem. This document defines the wire-level details — each framework's developer-facing API is idiomatic to its language and defined in its own PLAN.md.

## 1. Feature Detection

Detect Nucleus vs plain PostgreSQL on connection:

```sql
SELECT VERSION();
-- Nucleus returns: "PostgreSQL 16.0 (Nucleus X.Y.Z — The Definitive Database)"
-- Plain PG returns: "PostgreSQL 16.x ..."
```

Parse the version string. If it contains "Nucleus", set `is_nucleus = true` and extract the Nucleus version. All Nucleus-specific APIs (KV, Vector, etc.) should return clear errors if called against plain PostgreSQL.

## 2. Error Format — RFC 7807

All frameworks MUST return errors as RFC 7807 Problem Details JSON:

```json
{
    "type": "https://neutron.dev/errors/{error-code}",
    "title": "Human Readable Title",
    "status": 404,
    "detail": "Specific error description",
    "instance": "/api/users/42"
}
```

**Required fields**: `type`, `title`, `status`, `detail`
**Optional fields**: `instance`, `errors` (for validation)

For human-facing HTML (SSR/UI) routes, an HTML representation of an error or
404 MAY be content-negotiated to clients that prefer HTML (`Accept:
text/html`) when the framework itself produces it — an unmatched path with no
application `not-found` page claiming it. Any client that prefers JSON, sends
no preference, or asks for a data representation MUST receive the Problem
Details document above — the JSON representation is never optional. An
application-provided error/404 page answers with its own representation for
every client.

### Standard Error Codes

| HTTP Status | `type` suffix | `title` |
|-------------|---------------|---------|
| 400 | `bad-request` | Bad Request |
| 401 | `unauthorized` | Unauthorized |
| 403 | `forbidden` | Forbidden |
| 404 | `not-found` | Not Found |
| 405 | `method-not-allowed` | Method Not Allowed |
| 409 | `conflict` | Conflict |
| 422 | `validation` | Validation Failed |
| 429 | `rate-limited` | Rate Limited |
| 500 | `internal` | Internal Server Error |

### Validation Error Format

```json
{
    "type": "https://neutron.dev/errors/validation",
    "title": "Validation Failed",
    "status": 422,
    "detail": "Request body failed validation",
    "errors": [
        {"field": "email", "message": "must be a valid email address", "value": "not-an-email"},
        {"field": "name", "message": "is required"}
    ]
}
```

## 3. Nucleus SQL Function Signatures

These are the ACTUAL SQL functions Nucleus exposes. All frameworks call these over pgwire. The developer-facing API wraps these idiomatically per language — the developer never writes raw SQL.

### 3.1 KV (Key-Value)

**Base Operations:**
| SQL Function | Signature | Returns |
|-------------|-----------|---------|
| `KV_GET` | `KV_GET(key TEXT)` | value or NULL |
| `KV_SET` | `KV_SET(key TEXT, value ANY [, ttl_secs BIGINT])` | `'OK'` |
| `KV_SETNX` | `KV_SETNX(key TEXT, value ANY [, ttl_secs BIGINT])` | BOOLEAN (true if set; with TTL = atomic lock acquire) |
| `KV_DEL` | `KV_DEL(key TEXT)` | BOOLEAN |
| `KV_CDEL` | `KV_CDEL(key TEXT, expected ANY)` | BOOLEAN (delete only if value matches — safe lock release) |
| `KV_CEXPIRE` | `KV_CEXPIRE(key TEXT, expected ANY, ttl_secs BIGINT)` | BOOLEAN (set TTL only if value matches — lease renewal) |
| `KV_EXISTS` | `KV_EXISTS(key TEXT)` | BOOLEAN |
| `KV_INCR` | `KV_INCR(key TEXT [, amount BIGINT])` | BIGINT (new value) |
| `KV_TTL` | `KV_TTL(key TEXT)` | BIGINT (-1=no TTL, -2=missing) |
| `KV_EXPIRE` | `KV_EXPIRE(key TEXT, ttl_secs BIGINT)` | BOOLEAN |
| `KV_DBSIZE` | `KV_DBSIZE()` | BIGINT |
| `KV_FLUSHDB` | `KV_FLUSHDB()` | `'OK'` |

**List Operations:**
| SQL Function | Signature | Returns |
|-------------|-----------|---------|
| `KV_LPUSH` | `KV_LPUSH(key TEXT, value ANY)` | BIGINT (length) |
| `KV_RPUSH` | `KV_RPUSH(key TEXT, value ANY)` | BIGINT (length) |
| `KV_LPOP` | `KV_LPOP(key TEXT)` | value or NULL |
| `KV_RPOP` | `KV_RPOP(key TEXT)` | value or NULL |
| `KV_LRANGE` | `KV_LRANGE(key TEXT, start BIGINT, stop BIGINT)` | TEXT (comma-separated) |
| `KV_LLEN` | `KV_LLEN(key TEXT)` | BIGINT |
| `KV_LINDEX` | `KV_LINDEX(key TEXT, index BIGINT)` | value or NULL |

**Hash Operations:**
| SQL Function | Signature | Returns |
|-------------|-----------|---------|
| `KV_HSET` | `KV_HSET(key TEXT, field TEXT, value ANY)` | BOOLEAN |
| `KV_HGET` | `KV_HGET(key TEXT, field TEXT)` | value or NULL |
| `KV_HDEL` | `KV_HDEL(key TEXT, field TEXT)` | BOOLEAN |
| `KV_HEXISTS` | `KV_HEXISTS(key TEXT, field TEXT)` | BOOLEAN |
| `KV_HGETALL` | `KV_HGETALL(key TEXT)` | TEXT (comma-separated field=value) |
| `KV_HLEN` | `KV_HLEN(key TEXT)` | BIGINT |

**Set Operations:**
| SQL Function | Signature | Returns |
|-------------|-----------|---------|
| `KV_SADD` | `KV_SADD(key TEXT, member TEXT)` | BOOLEAN |
| `KV_SREM` | `KV_SREM(key TEXT, member TEXT)` | BOOLEAN |
| `KV_SMEMBERS` | `KV_SMEMBERS(key TEXT)` | TEXT (comma-separated) |
| `KV_SISMEMBER` | `KV_SISMEMBER(key TEXT, member TEXT)` | BOOLEAN |
| `KV_SCARD` | `KV_SCARD(key TEXT)` | BIGINT |

**Sorted Set Operations:**
| SQL Function | Signature | Returns |
|-------------|-----------|---------|
| `KV_ZADD` | `KV_ZADD(key TEXT, score FLOAT8, member TEXT)` | BOOLEAN |
| `KV_ZRANGE` | `KV_ZRANGE(key TEXT, start BIGINT, stop BIGINT)` | TEXT (comma-separated) |
| `KV_ZRANGEBYSCORE` | `KV_ZRANGEBYSCORE(key TEXT, min FLOAT8, max FLOAT8)` | TEXT |
| `KV_ZREM` | `KV_ZREM(key TEXT, member TEXT)` | BOOLEAN |
| `KV_ZCARD` | `KV_ZCARD(key TEXT)` | BIGINT |

**HyperLogLog:**
| SQL Function | Signature | Returns |
|-------------|-----------|---------|
| `KV_PFADD` | `KV_PFADD(key TEXT, element TEXT)` | BOOLEAN |
| `KV_PFCOUNT` | `KV_PFCOUNT(key TEXT)` | BIGINT (approx distinct) |

### 3.2 Vector

| SQL Function | Signature | Returns |
|-------------|-----------|---------|
| `VECTOR` | `VECTOR(json_array TEXT)` | vector type |
| `VECTOR_DIMS` | `VECTOR_DIMS(v VECTOR)` | BIGINT |
| `VECTOR_DISTANCE` | `VECTOR_DISTANCE(v1 VECTOR, v2 VECTOR [, metric TEXT])` | FLOAT8 |
| `COSINE_DISTANCE` | `COSINE_DISTANCE(v1, v2)` | FLOAT8 |
| `INNER_PRODUCT` | `INNER_PRODUCT(v1, v2)` | FLOAT8 |

Metrics for `VECTOR_DISTANCE`: `'l2'` (default), `'cosine'`, `'inner'`/`'ip'`/`'dot'`

**Vector Search Pattern** (use ORDER BY + LIMIT):
```sql
SELECT id, VECTOR_DISTANCE(embedding, VECTOR('[1.0, 2.0, 3.0]'), 'cosine') AS distance
FROM items
ORDER BY distance
LIMIT 10
```

**Vector Index Creation:**
```sql
CREATE INDEX idx ON table USING HNSW (column) WITH (metric = 'cosine', ef = 200, m = 16)
```

The engine enforces two rules at DDL time:

- An `HNSW` index requires the table to have a **single-column integer PRIMARY KEY**
  (`INT`/`BIGINT`/`SERIAL`/`BIGSERIAL`). Postings are keyed on it; without one they would be
  positional and resolve to the wrong rows after a `DELETE` or under a `WHERE`.
- `WITH (metric = '…')` is accepted only on `HNSW` and `IVFFLAT` indexes. An unknown
  `USING` method (e.g. `USING VECTOR`) silently builds a BTree, so pairing it with `metric`
  is rejected.

**Collection DDL** — every SDK's `createCollection(name, dimension, metric)` emits exactly:
```sql
CREATE TABLE IF NOT EXISTS <name> (rid BIGSERIAL PRIMARY KEY, id TEXT NOT NULL UNIQUE, embedding VECTOR(<dimension>), metadata JSONB DEFAULT '{}')
CREATE INDEX IF NOT EXISTS <index> ON <name> USING HNSW (embedding) WITH (metric = '<metric>')
```
`<index>` is `idx_<name>_embedding` (Python: `idx_<name>_vec`). `rid` exists only to satisfy
the HNSW rule; insert, search, delete and count address the caller's `id`, which stays
`UNIQUE` so `ON CONFLICT (id)` upserts work.

Collections created before this schema keep their old `id TEXT PRIMARY KEY` table and
whatever index they got — both statements are `IF NOT EXISTS` and the index name is
unchanged, so re-calling `createCollection` on one that has its index is a no-op. Such a
collection has no HNSW index; recreate it to get one. An old-schema table with **no** index —
left behind when `createCollection` failed its index step on an engine that already enforced
the rules above — still fails the HNSW rule on re-call, exactly as it did before; drop and
recreate it.

### 3.3 TimeSeries

| SQL Function | Signature | Returns |
|-------------|-----------|---------|
| `TS_INSERT` | `TS_INSERT(series TEXT, timestamp_ms BIGINT, value NUMERIC)` | `'OK'` |
| `TS_LAST` | `TS_LAST(series TEXT)` | FLOAT8 or NULL |
| `TS_COUNT` | `TS_COUNT(series TEXT)` | BIGINT |
| `TS_RANGE_COUNT` | `TS_RANGE_COUNT(series TEXT, start_ms BIGINT, end_ms BIGINT)` | BIGINT |
| `TS_RANGE_AVG` | `TS_RANGE_AVG(series TEXT, start_ms BIGINT, end_ms BIGINT)` | FLOAT8 or NULL |
| `TS_RETENTION` | `TS_RETENTION(max_age_ms BIGINT)` | `'OK'` (global retention policy) |
| `TIME_BUCKET` | `TIME_BUCKET(bucket_millis BIGINT, timestamp_ms BIGINT)` | BIGINT (bucket start, ms) |

Note: `TS_MATCH(text, tsquery)` exists but is a text-search matcher returning BOOLEAN — it is
not a series-name pattern filter. There is no raw point-range-fetch function; range reads are
limited to `TS_RANGE_COUNT`/`TS_RANGE_AVG`.

### 3.4 Document

| SQL Function | Signature | Returns |
|-------------|-----------|---------|
| `DOC_INSERT` | `DOC_INSERT(json TEXT)` | BIGINT (doc ID) |
| `DOC_GET` | `DOC_GET(id BIGINT)` | TEXT (JSON) or NULL |
| `DOC_QUERY` | `DOC_QUERY(json_query TEXT)` | TEXT (comma-separated IDs) |
| `DOC_PATH` | `DOC_PATH(id BIGINT, key1 TEXT [, key2, ...])` | value or NULL |
| `DOC_UPDATE` | `DOC_UPDATE(id BIGINT, json TEXT)` | BOOLEAN |
| `DOC_DELETE` | `DOC_DELETE(id BIGINT)` | BOOLEAN |
| `DOC_COUNT` | `DOC_COUNT()` | BIGINT |

There is no `documents` table — documents live in a dedicated store reachable only through
these functions. Doc IDs are unsigned integers (text-encoded integers accepted over pgwire).

Plus standard JSONB functions: `JSONB_BUILD_OBJECT`, `JSONB_BUILD_ARRAY`, `JSON_EXTRACT_PATH`, `JSON_EXTRACT_PATH_TEXT`, `JSON_SET`, `JSON_PRETTY`, `JSON_STRIP_NULLS`, etc.

### 3.5 Full-Text Search

| SQL Function | Signature | Returns |
|-------------|-----------|---------|
| `FTS_INDEX` | `FTS_INDEX(doc_id BIGINT, text TEXT)` | BOOLEAN |
| `FTS_SEARCH` | `FTS_SEARCH(query TEXT, limit BIGINT)` | TEXT (JSON array [{doc_id, score}]) |
| `FTS_FUZZY_SEARCH` | `FTS_FUZZY_SEARCH(query TEXT, max_distance BIGINT, limit BIGINT)` | TEXT (JSON array) |
| `FTS_REMOVE` | `FTS_REMOVE(doc_id BIGINT)` | BOOLEAN |
| `FTS_DOC_COUNT` | `FTS_DOC_COUNT()` | BIGINT |
| `FTS_TERM_COUNT` | `FTS_TERM_COUNT()` | BIGINT |

### 3.6 Graph

| SQL Function | Signature | Returns |
|-------------|-----------|---------|
| `GRAPH_ADD_NODE` | `GRAPH_ADD_NODE(label TEXT [, properties_json TEXT])` | BIGINT (node ID) |
| `GRAPH_ADD_EDGE` | `GRAPH_ADD_EDGE(from_id BIGINT, to_id BIGINT, type TEXT [, props_json TEXT])` | BIGINT (edge ID) |
| `GRAPH_DELETE_NODE` | `GRAPH_DELETE_NODE(node_id BIGINT)` | BOOLEAN |
| `GRAPH_DELETE_EDGE` | `GRAPH_DELETE_EDGE(edge_id BIGINT)` | BOOLEAN |
| `GRAPH_QUERY` | `GRAPH_QUERY(cypher TEXT)` | TEXT (JSON {columns, rows}) |
| `GRAPH_NEIGHBORS` | `GRAPH_NEIGHBORS(node_id BIGINT [, direction TEXT])` | TEXT (JSON array of `{neighbor_id, edge_id, edge_type}`) |
| `GRAPH_SHORTEST_PATH` | `GRAPH_SHORTEST_PATH(from_id BIGINT, to_id BIGINT)` | TEXT (JSON array of IDs) or NULL if no path |
| `GRAPH_NODE_COUNT` | `GRAPH_NODE_COUNT()` | BIGINT |
| `GRAPH_EDGE_COUNT` | `GRAPH_EDGE_COUNT()` | BIGINT |

Direction: `'out'` (default), `'in'`, `'both'`

### 3.7 Geo/Spatial

| SQL Function | Signature | Returns |
|-------------|-----------|---------|
| `GEO_DISTANCE` / `ST_DISTANCE` | `GEO_DISTANCE(lat1, lon1, lat2, lon2)` | FLOAT8 (meters, haversine) |
| `GEO_DISTANCE_EUCLIDEAN` / `ST_DISTANCE_EUCLIDEAN` | `(x1, y1, x2, y2)` | FLOAT8 |
| `GEO_WITHIN` / `ST_DWITHIN` | `(lat1, lon1, lat2, lon2, radius_m)` | BOOLEAN |
| `GEO_AREA` / `ST_AREA` | `(x1, y1, x2, y2, x3, y3, ...)` — at least 3 coordinate pairs (polygon) | FLOAT8 |
| `ST_MAKEPOINT` | `ST_MAKEPOINT(x, y)` | TEXT (WKT `'POINT(x y)'`) |
| `ST_X` | `ST_X(point)` | FLOAT8 (longitude) |
| `ST_Y` | `ST_Y(point)` | FLOAT8 (latitude) |

### 3.8 Blob

| SQL Function | Signature | Returns |
|-------------|-----------|---------|
| `BLOB_STORE` | `BLOB_STORE(key TEXT, data_hex TEXT [, content_type TEXT])` | BOOLEAN |
| `BLOB_GET` | `BLOB_GET(key TEXT)` | TEXT (hex-encoded) or NULL |
| `BLOB_DELETE` | `BLOB_DELETE(key TEXT)` | BOOLEAN |
| `BLOB_META` | `BLOB_META(key TEXT)` | TEXT (JSON `{size, content_type, created_at, updated_at}`, timestamps in ms) or NULL |
| `BLOB_TAG` | `BLOB_TAG(key TEXT, tag_key TEXT, tag_value TEXT)` | BOOLEAN |
| `BLOB_LIST` | `BLOB_LIST([prefix TEXT])` | TEXT (JSON array of key strings) |
| `BLOB_COUNT` | `BLOB_COUNT()` | BIGINT |
| `BLOB_DEDUP_RATIO` | `BLOB_DEDUP_RATIO()` | FLOAT8 |

### 3.9 Streams (Append-Only Logs)

| SQL Function | Signature | Returns |
|-------------|-----------|---------|
| `STREAM_XADD` | `STREAM_XADD(stream TEXT, field1 TEXT, val1 ANY, ...)` | TEXT (entry ID) |
| `STREAM_XLEN` | `STREAM_XLEN(stream TEXT)` | BIGINT |
| `STREAM_XRANGE` | `STREAM_XRANGE(stream TEXT, start BIGINT\|TEXT, end BIGINT\|TEXT, count BIGINT)` | TEXT (JSON) |
| `STREAM_XREAD` | `STREAM_XREAD(stream TEXT, last_id BIGINT\|TEXT, count BIGINT)` | TEXT (JSON) |
| `STREAM_XGROUP_CREATE` | `STREAM_XGROUP_CREATE(stream TEXT, group TEXT, start_id BIGINT [, recreate BOOLEAN])` | BOOLEAN |
| `STREAM_XREADGROUP` | `STREAM_XREADGROUP(stream TEXT, group TEXT, consumer TEXT, count BIGINT)` | TEXT |
| `STREAM_XACK` | `STREAM_XACK(stream TEXT, group TEXT, id_ms BIGINT, id_seq BIGINT)` | BIGINT (count acknowledged) |

Reads on a nonexistent stream return an empty string (`''`), not `'[]'` — clients must treat
empty text as an empty result before JSON-parsing.

**`STREAM_XGROUP_CREATE` raises `BUSYGROUP` on a group that already exists**, matching Redis
and the RESP `XGROUP CREATE` surface. It used to overwrite the group — resetting its cursor,
dropping its pending list and returning `true` — so a re-run of idempotent startup code
silently redelivered the whole stream or silently abandoned everything unacked. Resetting a
group is still available, as the explicit fourth argument `recreate => true`.

**`STREAM_XREADGROUP` is the exception: it raises instead of reading empty.** A call naming a
stream or a consumer group that does not exist fails with `NOGROUP No such consumer group
'<group>' for stream '<stream>'` (2026-08-20, S31-05). It has to: an empty batch is exactly
what "caught up" looks like, so a consumer whose group had vanished concluded it had nothing
to do and silently skipped everything it had not yet processed. Redis answers `NOGROUP` here
and so does this engine's RESP surface. An existing group with nothing new still returns `'[]'`
normally, so the error means "this group is not there", never "no new entries".

**Positions take either form, and they are not equivalent.** A BIGINT is a bare millisecond;
a TEXT `'<ms>-<seq>'` is the id `STREAM_XADD` returned. Ids carry a sequence, so several
entries can share a millisecond, and a millisecond therefore cannot address one: `XREAD` from
a bare millisecond resumes after that *whole* millisecond and will not serve entries still
inside it. **A consumer resuming from its last-seen position must pass the id, not the
millisecond** — passing the millisecond silently loses every entry appended alongside the one
it last read. `STREAM_XACK` accepts both forms for the same reason.

### 3.10 PubSub

| SQL Function | Signature | Returns |
|-------------|-----------|---------|
| `PUBSUB_PUBLISH` | `PUBSUB_PUBLISH(channel TEXT, message TEXT)` | BIGINT (subscribers reached) |
| `PUBSUB_CHANNELS` | `PUBSUB_CHANNELS()` | TEXT (comma-separated; any pattern argument is ignored) |
| `PUBSUB_SUBSCRIBERS` | `PUBSUB_SUBSCRIBERS(channel TEXT)` | BIGINT |

Subscriptions use PostgreSQL `LISTEN`/`NOTIFY` semantics or the `SUBSCRIBE(channel)` function.

### 3.11 Columnar

| SQL Function | Signature | Returns |
|-------------|-----------|---------|
| `COLUMNAR_INSERT` | `COLUMNAR_INSERT(table TEXT, col1 TEXT, val1 ANY [, col2, val2, ...])` — variadic pairs, odd arg count ≥ 3 | `'OK'` |
| `COLUMNAR_COUNT` | `COLUMNAR_COUNT(table TEXT)` | BIGINT |
| `COLUMNAR_SUM` | `COLUMNAR_SUM(table TEXT, column TEXT)` | NUMERIC |
| `COLUMNAR_AVG` | `COLUMNAR_AVG(table TEXT, column TEXT)` | FLOAT8 |
| `COLUMNAR_MIN` | `COLUMNAR_MIN(table TEXT, column TEXT)` | ANY |
| `COLUMNAR_MAX` | `COLUMNAR_MAX(table TEXT, column TEXT)` | ANY |

### 3.12 Datalog

| SQL Function | Signature | Returns |
|-------------|-----------|---------|
| `DATALOG_ASSERT` | `DATALOG_ASSERT(fact TEXT)` | BOOLEAN |
| `DATALOG_RETRACT` | `DATALOG_RETRACT(fact TEXT)` | BOOLEAN |
| `DATALOG_RULE` | `DATALOG_RULE(rule TEXT)` — whole rule as one string | TEXT (status) |
| `DATALOG_QUERY` | `DATALOG_QUERY(query TEXT)` | TEXT (JSON array of arrays) |
| `DATALOG_CLEAR` | `DATALOG_CLEAR(predicate TEXT)` | TEXT (status) |
| `DATALOG_IMPORT_GRAPH` | `DATALOG_IMPORT_GRAPH(predicate TEXT)` | TEXT (status, `'IMPORTED N ...'`) |

### 3.13 CDC (Change Data Capture)

| SQL Function | Signature | Returns |
|-------------|-----------|---------|
| `CDC_READ` | `CDC_READ(after_sequence BIGINT, limit BIGINT)` | TEXT (JSON array of `{seq, table, change, ts}`) |
| `CDC_COUNT` | `CDC_COUNT()` | BIGINT |
| `CDC_TABLE_READ` | `CDC_TABLE_READ(table TEXT, after_sequence BIGINT, limit BIGINT)` | TEXT (JSON array of `{seq, table, change, ts}`) |

## 3.14 Transactions and Isolation

Every SDK exposes transactions. Until this section existed, none of them agreed
on what a failed one means — and an audit found **zero** clients handling a
serialization failure, so every SDK surfaced a retryable conflict to
application code as a hard error. That was not seven independent oversights;
it was a gap in this document.

### Isolation levels

Nucleus accepts the PostgreSQL levels. What it actually provides depends on the
storage engine, and an engine that cannot honour a requested level **MUST
refuse it** rather than silently running weaker:

| engine | provides | mechanism |
|---|---|---|
| `BufferedDiskEngine` (server default) | SERIALIZABLE | table-level strict 2PL, wait-die |
| `MvccStorageAdapter` (`--memory`, embedded) | SERIALIZABLE | SSI |
| `MemoryEngine` | READ COMMITTED | none |

Two consequences SDKs must document:

- The guarantee holds **only among SERIALIZABLE transactions**, as in
  PostgreSQL. A concurrent read-committed session can still write a table a
  serializable transaction is reading.
- Under table-level 2PL a **hot table serializes**. SERIALIZABLE is for where
  the guarantee is needed, not a default to switch on globally.

### Error classification — REQUIRED

Classify by **SQLSTATE**, never by message text. The code is the contract; the
message is free-form and changes.

| SQLSTATE | meaning | retry? |
|---|---|---|
| `40001` | serialization failure — conflict lost (2PL kill or SSI abort) | **YES**, re-run the whole transaction |
| `25P02` | statement issued after the transaction was already aborted | **YES**, re-run the whole transaction |
| `55P03` | `lock_not_available` — `lock_timeout` elapsed | **NO** |

`55P03` is the one that must not be lumped in with the others. It means the
lock is still held, so retrying spins against something that is not moving —
one stuck transaction becomes a busy loop. Surface it with the `lock_timeout`
hint instead.

Classification MUST see through wrapping (`errors.As` in Go, the `cause` chain
in JS, `sqlstate`/`pgcode` in Python): every layer between driver and
application adds context, so a classifier that only works on the bare driver
error works nowhere real.

### Retry helper — REQUIRED

Each SDK MUST provide a managed transaction helper that retries serialization
failures. PostgreSQL drivers deliberately do not do this — they surface the
code and stop, leaving the decision to the application, and a framework SDK
*is* that layer.

Required behaviour:

1. Re-run the **entire** transaction body on `40001`/`25P02`, bounded attempts.
2. Never retry `55P03`, or any other SQLSTATE.
3. **Full-jitter** backoff. Two conflicting transactions that retry in lockstep
   collide again on the same schedule, and under wait-die the younger one loses
   every round — a fixed backoff can starve it indefinitely.
4. Roll back on panic/exception. An abandoned exclusive lock blocks every other
   serializable transaction on that table until the session is dropped.
5. Document that the callback **must be idempotent outside the database**: it
   can run more than once, and only its database work is rolled back between
   attempts.

Reference implementations: `go/nucleus/retry.go` (`Client.WithTx`),
`python/neutron/nucleus/retry.py` (`with_tx`),
`typescript/packages/neutron-nucleus/src/retry.ts` (`withRetry`).

Each ships a test asserting a `55P03` is attempted **exactly once** — that is
the assertion that fails if someone later collapses the classifier into a
single "is this retryable" check.

### Observability

Servers expose `nucleus_lock_waits_total`,
`nucleus_lock_wait_duration_seconds`, `nucleus_lock_deadlock_kills_total`,
`nucleus_lock_timeouts_total` and `nucleus_locks_held`. A rising
`lock_deadlock_kills` rate is the signal that a workload is contending on one
table and needs finer-grained access, not a bigger retry budget.

## 4. OpenAPI Specification

All frameworks MUST generate OpenAPI 3.1 specs with these conventions:

- **Info**: title and version from app configuration
- **Paths**: auto-generated from registered routes
- **Schemas**: auto-generated from handler input/output types
- **Error responses**: reference shared RFC 7807 schema
- **Content type**: `application/json` default, `application/problem+json` for errors
- **Serve at**: `/openapi.json` (spec) and `/docs` (interactive UI)

## 5. Middleware Order

All frameworks SHOULD apply middleware in this default order (outermost first):

1. Request ID generation
2. Logging (structured)
3. Recovery / panic handler
4. CORS
5. Compression
6. Rate limiting
7. Authentication
8. Timeout
9. OpenTelemetry tracing
10. **Route handler**

### Request-forgery protection

Request-forgery protection is optional. When an SDK's default stack offers
it, as a cross-origin check on Fetch metadata (`Sec-Fetch-Site`, else
`Origin` against `Host`) or as token CSRF, it MUST sit **after rate limiting
and before authentication**. When it falls back to `Origin` and knows the
site's scheme (a TLS listener, or configuration behind a proxy), it SHOULD
compare the scheme as well as the host, so an `http://` page on the same host
is not treated as same-origin with an `https://` site. A forged request is then refused before it
reaches authentication, a CORS preflight is still answered by the CORS layer,
and rate limiting counts forged requests like any other. A refusal is a `403`
with the `forbidden` problem type from §2.

These checks cover unsafe methods only. A WebSocket upgrade is a `GET`, so no
forgery middleware sees it. A WebSocket handler MUST therefore check the
`Origin` header itself before it upgrades: by default it accepts a request
whose `Origin` host equals the request's `Host`, plus an explicit list of
trusted origins, and it refuses any other origin with `403`. A request
without `Origin` comes from a non-browser client and MAY be accepted. Without
this check, any web page can open a socket that carries the user's cookies
(cross-site WebSocket hijacking).

Go: `neutron.CrossOrigin` (`DefaultStackConfig.CrossOrigin`) and the `Origin`
check in `neutronrealtime.NewWebSocketHandler` (`TrustedOrigins`).

## 6. Configuration Environment Variables

All frameworks MUST support these environment variables. `{PREFIX}` is `NEUTRON` in every SDK (`NEUTRON_HOST`, `NEUTRON_PORT`, …), and the variables MUST take effect without adapter- or application-specific configuration: an app started without an explicit listen address listens on `NEUTRON_HOST`:`NEUTRON_PORT`.

| Variable | Description | Default |
|----------|-------------|---------|
| `{PREFIX}_HOST` | Server bind address | `0.0.0.0` |
| `{PREFIX}_PORT` | Server port | `8080` (Go/Zig), `8000` (Python) |
| `{PREFIX}_DATABASE_URL` | PostgreSQL/Nucleus connection URL | required |
| `{PREFIX}_LOG_LEVEL` | Logging level | `info` |
| `{PREFIX}_LOG_FORMAT` | Log format (`json` or `text`) | `json` |

Connection URL format: `postgres://user:password@host:port/database`

## 7. Health Check Endpoint

All frameworks SHOULD register a default health check:

```
GET /health → 200 { "status": "ok", "nucleus": "connected" | "disconnected" | "unconfigured", "version": "X.Y.Z" }
```

`nucleus` reflects the HEALTH of the nucleus dependency:
- `"connected"` — configured and reachable/healthy
- `"disconnected"` — configured but unreachable/unhealthy (`status` → `"degraded"`; MAY return `503`)
- `"unconfigured"` — no nucleus configured for this service (not an error)

Feature detection (is the connected DB a Nucleus instance vs plain Postgres) is §1, not `/health`.

## 8. Graceful Shutdown

All frameworks MUST:
1. Catch `SIGTERM` and `SIGINT`
2. Stop accepting new connections (a connection attempted after the signal is refused, or answered `503`)
3. Drain in-flight requests (configurable timeout, default 30s)
4. Run OnStop lifecycle hooks in reverse registration order
5. Close database connections
6. Exit cleanly, with status 0 after a completed drain

### Long-lived responses

A response that ends only when its client leaves (an SSE stream, a WebSocket,
a long poll) would otherwise hold the drain open for its whole timeout and
then be cut. When the drain starts (step 2), the framework MUST signal such
responses to end:

- An SSE stream ends its response, so the client reconnects to a live
  instance (§10).
- A WebSocket closes with status `1001` (going away).

They MUST NOT hold the drain for its full timeout. Ordinary in-flight requests
are not signalled and drain as in step 3. The process MUST NOT exit (step 6)
until these responses have finished ending, so a WebSocket client receives
its `1001` close frame rather than a dropped connection; this wait is bounded
by the same drain timeout.

Go: `App.Run` closes `neutron.ShutdownSignal(ctx)` when the drain starts, and
`NewSSEHandler` and the `neutronrealtime` WebSocket handlers watch it. They
also call `neutron.HoldDrain`, and `App.Run` waits for them after
`http.Server.Shutdown`, which does not track hijacked connections. An app
that runs its own `http.Server` wires both with `neutron.Drain`. The other
SDKs do not conform yet (§12).

## 9. Workflow Event-Log Wire Format (v1)

Durable workflows (`@neutron-build/workflow` and future language SDKs)
share one event-sourced log format so a run started by one SDK can be
resumed by another. The log is the only state; replay is deterministic.

**Storage:** one Nucleus stream per run — `wf:{runId}` — one entry per
event: `STREAM_XADD('wf:{runId}', 'event', '<json>')`. Full-log reads use
XRANGE from 0. Run metadata (queryable) lives in Document collection
`wf_runs`; executor leases in KV under `wf:lease:{runId}` using
`KV_SETNX(key, token, ttl)` / `KV_CEXPIRE` / `KV_CDEL`.

**Event envelope (JSON):**

```json
{ "v": 1, "seq": 3, "type": "step-completed", "at": "2026-07-03T12:00:00Z",
  "name": "charge", "data": { "result": { "ok": true } } }
```

- `v` — format version (this document describes v1).
- `seq` — per-run, strictly increasing, assigned at append. Readers MUST
  dedupe by seq keeping the FIRST entry in stream order (executor lease
  races may append duplicates; effects are at-least-once).
- `at` — ISO-8601 append time. Informational only: replay MUST NOT
  branch on it.
- `name` — step name, event name, or absent.

**Event types.** CURSOR events record the workflow's own operations in
execution order; replay walks them one-by-one and any type/name mismatch
with the code is nondeterminism (fail the execution pass, NEVER the run):

| type | name | data |
|------|------|------|
| `step-completed` | step | `{ result: any }` (JSON-normalized) |
| `step-failed` | step | `{ error: { message }, attempt: n }` — attempts ≤ the step's retry budget replay as consumed retries; beyond it, as the terminal error |
| `now` | — | `{ value: epoch_ms }` |
| `random` | — | `{ value: float }` |
| `sleep-started` | — | `{ until: ISO-8601 }` |
| `event-waiting` | event | — |

EXTERNAL events are appended from outside a suspended run and are
rebuilt into FIFO buffers on replay (per name for `event-received`), so
early signals buffer until consumed:

| type | name | data |
|------|------|------|
| `sleep-completed` | — | — (wakes the oldest pending sleep) |
| `event-received` | event | `{ payload: any }` |

ENVELOPE events: `run-started` (`{ workflow, input }` — seq 0; input on
resume comes from here, never the caller), `run-completed`
(`{ output }`), `run-failed` (`{ error: { message } }`). Terminal events
short-circuit idempotently, after validating the workflow name.

**Determinism rules for SDK authors:** code between context calls must
be deterministic; all I/O inside steps; step results and event payloads
are observed post-JSON on first execution (never hand code a value JSON
cannot round-trip); v1 workflows are sequential — no concurrent context
operations within one run.

## 10. Streaming Responses (Server-Sent Events)

Applies to every SDK that streams `text/event-stream` responses. The golden
file `contracts/streaming/sse-framing.json` gives the exact bytes for each
case and the inputs that must be refused; its README states the rules in
prose.

**Framing — REQUIRED:**

1. Each line of an event's data is written as its own `data:` field. CRLF, a
   lone CR and a lone LF each end a line, as the SSE parser treats them, so a
   payload cannot end its event early or inject `event:`, `id:` or `retry:`
   fields. Empty data, and the empty line after a trailing line break, are
   still written as a `data:` field.
2. An event name or ID containing CR or LF, an ID containing NUL (the parser
   ignores such an ID), and a negative retry MUST be refused with an error,
   and nothing of that event is written.
3. Each event is written whole. Events sent from several threads or tasks at
   once MUST NOT interleave.

An SDK SHOULD reproduce the golden bytes exactly: `id:`, `event:`, `retry:`,
then the data lines, each `name: value` with one space after the colon. Field
order and that space do not change what a client receives, so an SDK that
differs only there is a fixture gap, not a wire bug.

**Lifetime — REQUIRED.** A stream's lifetime MUST NOT be capped by a
whole-response server timeout (Go's `Server.WriteTimeout`) or by the timeout
middleware of §5. A stream SHOULD still bound each write, so a client that
stops reading frees the handler. A stream ends when its client disconnects,
when a write fails, and when the graceful drain starts (§8, long-lived
responses).

**Heartbeat — SHOULD.** While a stream is otherwise idle, it SHOULD write the
comment frame `: ping` followed by a blank line at least every 30 seconds.
Proxies and load balancers that close quiet connections then keep it open,
and a vanished client is noticed at the next write. Clients ignore comments.

**Resume — SHOULD, when offered.** An SDK that offers resumable streams uses
the SSE mechanism: each event carries an `id:`, the browser sends the last one
back in the `Last-Event-ID` request header when it reconnects, and the server
replays what came after it. When the server cannot prove the replay is
complete (the events have left its history, or the ID predates a restart, was
issued by another replica, or names an earlier incarnation of the stream), it
MUST say so explicitly instead of replaying a partial history as if it were
whole. A bare sequence number cannot prove this, because counters restart and
replicas number independently: an ID MUST also identify the history it
belongs to (Go uses a random per-incarnation epoch, `epoch:seq`), and an ID
from another history MUST get the reset signal. Go's documented signal is an
`event: reset` event, after which the client reloads its state.
`Last-Event-ID` is client input and is parsed before it is trusted.

Go: `neutronrealtime.NewSSEHandler` (heartbeat every 15 s by default, a rolling
30 s per-write deadline, `SSEStream.Send` safe for concurrent use,
`SSEStream.LastEventID`), and the resumable pattern over `Hub.SubscribeFrom`
and `neutronrealtime.Cursor` in
`Example_resumableSSE`. `TestSSEFramingGolden` reads the golden file.

## 11. Recurring Schedules

Applies to every SDK that offers recurring (cron) jobs. These rules are SHOULD
for such an SDK, so that a schedule fires at the same instants whichever SDK
runs it. The golden file `contracts/schedule/golden.json` lists, for each case,
a spec, an IANA zone, a start instant and the next occurrences; its README
states the rules in prose. Today only Go consumes it (§12).

**Spec syntax.**

- Five fields: minute, hour, day of month, month, day of week, with `*`,
  lists, ranges, steps, and month and weekday names. A leading seconds field
  is not part of the contract.
- When both day of month and day of week are restricted, a day matching
  **either** fires (Vixie cron). When either one allows every value, both must
  match. A field allows every value when it lists all of them (`*`, or a range
  or list covering the field).
- The descriptors `@yearly`, `@annually`, `@monthly`, `@weekly`, `@daily`,
  `@midnight` and `@hourly`.
- `@every <duration>` is elapsed time aligned to the Unix epoch: it fires at
  every multiple of the duration since `1970-01-01T00:00:00Z`, ignoring the
  zone. Independent processes therefore compute the same instants, and a
  shared store can deduplicate them.

**Zone.** Each schedule is evaluated in its own IANA zone, given with the spec
(`CRON_TZ=<zone>`) or from data. An unknown zone is an error, never a silent
fallback to UTC or local time. Without a zone, the process's local zone
applies.

**Daylight saving, Vixie cron rules.**

- A pattern whose hour field names specific hours is matched on the zone's
  wall clock. A wall time that a fall-back repeats fires once, at its first
  instant. A wall time that a spring-forward skips fires once, at the first
  instant after the jump, and several skipped times coalesce into that one
  run.
- A pattern whose hour field allows every hour steps through elapsed time:
  the repeated hour fires again and the skipped hour produces nothing.

**Missed occurrences.** Occurrences missed while the process was down or the
host was asleep coalesce into one catch-up run of the latest one that is due,
not one run each. A schedule with no stored history never back-fills: its
first occurrence is the first one after it is loaded. An SDK MAY let a
schedule skip the catch-up, or skip one that is too late to be useful.

**At most once per occurrence.** Each occurrence is claimed in a store before
its work runs, as a compare-and-set on the latest claimed instant that is
durable once it succeeds. A crash mid-run is not replayed, a restart does not
repeat a claimed occurrence, and processes sharing a store run each occurrence
once between them. Work that must happen at least once is enqueued as a
durable job from the scheduled run.

**Clock steps.** These guarantees assume clocks that agree to within a small
tolerance (Go: one minute). A process whose clock runs ahead could otherwise
claim an occurrence in the future, after which nothing earlier can be
claimed: the schedule stalls until real time reaches it, for every process
sharing the store. A store with a clock of its own (a database) SHOULD refuse
a claim later than its clock plus the tolerance. A scheduler that finds the
latest claim further ahead of its clock than the tolerance MUST NOT stall: it
carries on from the current time without back-filling, and MUST NOT claim the
future occurrence again. Of the occurrences a fast clock claimed, an SDK that
stores only the latest claim can remember only that one, so an earlier one
may run again when real time reaches it; the SDK documents this.

Go: `neutronjobs/scheduler` (`Cron`, `InLocation`, `Every`, `Store`,
`NewMemoryStore`, `NewFileStore`) and `neutronjobs.Queue.Schedule`, which runs
on it, with `neutronjobs.NewSQLScheduleStore` as the store shared across
replicas. `TestCronGolden` reads the golden file.

## 12. Conformance Status

What each SDK does today against the sections above, so that nothing claims
more than the code does. "Not assessed" means nobody has checked; it is not a
pass. Open items are tracked in `AUDIT_OPEN.md` (cross-language follow-ups
F1–F10).

### Streaming (§10) and long-lived responses (§8)

| SDK | Framing | Heartbeat | Resume | Ends on drain |
|---|---|---|---|---|
| Go | Conforms; consumes the golden file | 15 s default | `Last-Event-ID` and an `event: reset` example over `Hub` history | Conforms (SSE and WebSocket) |
| TypeScript | No general SSE helper; `neutron-ai` writes single-line JSON data | Not assessed | None | No (F8) |
| Rust | Does not conform: `event`, `id` and comment are written without refusing CR/LF, and a lone CR in data is not a line break (F5) | Opt-in `keep_alive`, off by default | None | No (F8) |
| Python | Does not conform: `event` and `id` are not checked, and data is split on LF only (F6) | None | None | No (F8) |
| Zig | Does not conform: data is split on LF only, `event` and `id` are not checked, and empty data writes no `data:` field (F10) | Not assessed | None | Not assessed |
| Elixir | Not assessed | Not assessed | Not assessed | Not assessed |

### Recurring schedules (§11)

| SDK | DOM/DOW | Zone | `@every` | DST | Catch-up | Claim before run |
|---|---|---|---|---|---|---|
| Go | OR | Per schedule (`CRON_TZ=`, `InLocation`) | Epoch-aligned | Vixie rules; consumes the golden file | Once | Yes (memory, file and SQL stores) |
| TypeScript | OR | Process local time only (F1) | None (F1) | Vixie rules, except that a skipped wall time fires one gap length later (02:30 in a one-hour gap fires at 03:30), so `0,30 2 * * *` fires twice on a spring-forward day (F1) | Once (Postgres driver) | Not assessed |
| Rust | AND (F2) | UTC only (F2) | None | Not applicable (UTC) | None | None |
| Python | AND (F3) | Process local time only (F3) | None | Not assessed | None | Single advisory-lock leader that is never replaced (F3) |

Zig and Elixir have no recurring-job API, so §11 does not apply to them.
