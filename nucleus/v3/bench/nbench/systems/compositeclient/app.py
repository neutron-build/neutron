#!/usr/bin/env python3
"""Composite-stack app glue (card NB-1 Work 4).

One application transaction against the PG17 + Redis 7 + Qdrant stack:
`BEGIN; INSERT INTO events ...` on one persistent psycopg connection,
`INCR <counter-key>` on one persistent hand-rolled RESP socket (inline
commands, `:N` replies — no redis client package), a Qdrant upsert with
`wait=true` on one persistent HTTP connection, then `COMMIT`. Every
`--query-every`-th transaction also runs the join: a filtered Qdrant
search (top `--join-limit`, a `must` filter on the transaction's
bucket) followed by `SELECT id, payload FROM events WHERE id = ANY(...)`
on the PG connection.

This file is the app glue and holds no harness policy: every knob —
ports, database, collection, counter key, transaction count, dimension,
join frequency and limit, ledger path — arrives as a command-line
argument from the driver, which is also where the values are recorded
into the row's provenance. The only constants here are the transaction
*shape* the card fixes: `bucket = id % 16`, `payload = "p-{id}"`,
`vector[i] = lcg(id * dim + i)` in [-1, 1].

Modes:
  init          create the schema: PG table, Redis counter reset to 0,
                Qdrant collection (HNSW m/ef_construction, payload
                index on the bucket field)
  traffic       measured app transactions; per-transaction ledger lines
                (JSONL, flushed as each transaction ends) and, on exit,
                the metrics JSON on stdout (one line)
  probe-traffic the same loop, but the first connection-level failure
                writes the ledger and exits 0 — the crash is the
                signal, not an error
  probe-verify  read the ledger, snapshot the post-restart state of all
                three systems, and write each snapshot as a JSON file
                next to the ledger; computes nothing (the rules live in
                the harness's composite-verify)
  version       print the client tool versions

Determinism (card NB-1 Work 4): ids continue from the current state —
PG `max(id)` and the Redis counter are read at start and recorded in
the ledger header — so the transaction stream, and therefore the final
state, is deterministic given the plan.
"""

import argparse
import http.client
import json
import math
import socket
import sys
import time

import psycopg

# Connection-level failures: the probe's crash signal (a killed server
# breaks these), distinct from driver errors (bad SQL, a missing
# collection), which fail the row loudly.
CONN_ERRORS = (
    psycopg.OperationalError,
    psycopg.InterfaceError,
    ConnectionError,
    socket.timeout,
    http.client.HTTPException,
)


def lcg_unit(seed: int) -> float:
    """Deterministic pseudo-random value in [-1, 1] from an integer.

    One LCG step (Knuth's constants) over the seed; the top 53 bits of
    the state map linearly onto [-1, 1]. Pure integer arithmetic, so
    the value is identical on every platform and Python version.
    """
    state = (seed * 6364136223846793005 + 1442695040888963407) % (1 << 64)
    return (state >> 11) / float(1 << 53) * 2.0 - 1.0


def vector_for(tid: int, dim: int) -> list:
    """The transaction's embedding: `vector[i] = lcg(id * dim + i)`."""
    return [lcg_unit(tid * dim + i) for i in range(dim)]


class RespConn:
    """A hand-rolled RESP connection using inline commands.

    Card NB-1 Work 4: `INCR key\\r\\n` inline command, read the `:N\\r\\n`
    reply — no redis client package. Only the four commands the row
    needs (INCR, GET, SET, DEL) are implemented, with a buffered line
    reader so one persistent socket serves the whole run.
    """

    def __init__(self, host: str, port: int, timeout: float = 30.0):
        self._sock = socket.create_connection((host, port), timeout=timeout)
        self._buf = b""

    def _read_line(self) -> bytes:
        while b"\r\n" not in self._buf:
            chunk = self._sock.recv(4096)
            if not chunk:
                raise ConnectionError("RESP connection closed mid-reply")
            self._buf += chunk
        line, self._buf = self._buf.split(b"\r\n", 1)
        return line

    def _read_exact(self, n: int) -> bytes:
        while len(self._buf) < n:
            chunk = self._sock.recv(4096)
            if not chunk:
                raise ConnectionError("RESP connection closed mid-bulk")
            self._buf += chunk
        data, self._buf = self._buf[:n], self._buf[n:]
        return data

    def _send(self, text: str) -> None:
        self._sock.sendall(text.encode() + b"\r\n")

    def incr(self, key: str) -> int:
        self._send(f"INCR {key}")
        line = self._read_line()
        if not line.startswith(b":"):
            raise ConnectionError(f"unexpected INCR reply {line!r}")
        return int(line[1:].decode())

    def delete(self, key: str) -> int:
        self._send(f"DEL {key}")
        line = self._read_line()
        if not line.startswith(b":"):
            raise ConnectionError(f"unexpected DEL reply {line!r}")
        return int(line[1:].decode())

    def set(self, key: str, value: str) -> None:
        self._send(f"SET {key} {value}")
        line = self._read_line()
        if line != b"+OK":
            raise ConnectionError(f"unexpected SET reply {line!r}")

    def get(self, key: str):
        """The key's value as bytes, or None when the key is absent."""
        self._send(f"GET {key}")
        line = self._read_line()
        if line == b"$-1":
            return None
        if not line.startswith(b"$"):
            raise ConnectionError(f"unexpected GET reply {line!r}")
        return self._read_exact(int(line[1:].decode()) + 2)[:-2]

    def close(self) -> None:
        try:
            self._sock.close()
        except OSError:
            pass


class QdrantConn:
    """One persistent HTTP connection to Qdrant (http.client)."""

    def __init__(self, host: str, port: int, timeout: float = 30.0):
        self._conn = http.client.HTTPConnection(host, port, timeout=timeout)

    def _request(self, method: str, path: str, body=None):
        payload = None if body is None else json.dumps(body)
        headers = {"Content-Type": "application/json"}
        self._conn.request(method, path, body=payload, headers=headers)
        resp = self._conn.getresponse()
        data = resp.read()
        if resp.status != 200:
            raise RuntimeError(
                f"qdrant {method} {path} -> HTTP {resp.status}: {data[:200]!r}"
            )
        return json.loads(data) if data else {}

    def upsert_wait(self, collection: str, point: dict) -> None:
        """One point upsert acknowledged with `wait=true` (§5.2 rule 3:
        the stack's durability is fixed, and the acknowledgement is
        what the probe's lost-embedding kind counts on)."""
        self._request(
            "PUT",
            f"/collections/{collection}/points?wait=true",
            {"points": [point]},
        )

    def search(self, collection: str, vector: list, limit: int, bucket: int) -> list:
        """Filtered top-k search on the transaction's bucket."""
        body = {
            "vector": vector,
            "limit": limit,
            "with_payload": False,
            "filter": {
                "must": [{"key": "bucket", "match": {"value": bucket}}]
            },
        }
        out = self._request("POST", f"/collections/{collection}/points/search", body)
        return [hit["id"] for hit in out.get("result", [])]

    def scroll_ids(self, collection: str, page: int = 256) -> list:
        """Every point id in the collection, in server order (the
        probe-verify snapshot filters them by the ledger's start)."""
        ids = []
        offset = None
        while True:
            body = {
                "limit": page,
                "with_payload": False,
                "with_vector": False,
            }
            if offset is not None:
                body["offset"] = offset
            out = self._request(
                "POST", f"/collections/{collection}/points/scroll", body
            )
            result = out.get("result", {})
            for point in result.get("points", []):
                ids.append(point["id"])
            offset = result.get("next_page_offset")
            if offset is None:
                return ids

    def recreate(
        self,
        collection: str,
        dim: int,
        m: int,
        ef_construction: int,
        payload_field: str,
    ) -> None:
        """Delete (when present) and create the collection with the
        HNSW parameters and the payload index on the bucket field."""
        try:
            self._request("GET", f"/collections/{collection}")
        except RuntimeError:
            pass  # 404: a fresh volume — the expected case
        else:
            self._request("DELETE", f"/collections/{collection}")
        self._request(
            "PUT",
            f"/collections/{collection}",
            {
                "vectors": {"size": dim, "distance": "Euclid"},
                # Qdrant's config field is `ef_construct` (the same key
                # the harness's own qdrant_create uses); anything else
                # is silently ignored and the collection falls back to
                # the default 100.
                "hnsw_config": {"m": m, "ef_construct": ef_construction},
            },
        )
        self._request(
            "PUT",
            f"/collections/{collection}/index",
            {"field_name": payload_field, "field_schema": "integer"},
        )

    def close(self) -> None:
        self._conn.close()


class Ledger:
    """The probe's ledger: a header line (the state traffic started
    from) and one JSONL line per attempted transaction, flushed as
    each transaction ends so a crash leaves the completed evidence on
    disk."""

    def __init__(self, path: str):
        self._f = open(path, "w", encoding="utf-8")

    def header(self, start_max_id: int, start_counter: int) -> None:
        self._f.write(
            json.dumps(
                {"start_max_id": start_max_id, "start_counter": start_counter}
            )
            + "\n"
        )
        self._f.flush()

    def txn(self, tid: int, kind: str, legs: dict) -> None:
        self._f.write(
            json.dumps({"id": tid, "kind": kind, "legs": legs}) + "\n"
        )
        self._f.flush()

    @staticmethod
    def read(path: str):
        """The ledger back: (start_max_id, start_counter, txn lines)."""
        start_max_id = None
        start_counter = None
        lines = []
        with open(path, "r", encoding="utf-8") as f:
            for raw in f:
                raw = raw.strip()
                if not raw:
                    continue
                if start_max_id is None:
                    header = json.loads(raw)
                    start_max_id = header["start_max_id"]
                    start_counter = header["start_counter"]
                else:
                    lines.append(json.loads(raw))
        if start_max_id is None:
            raise RuntimeError(f"ledger {path} has no header line")
        return start_max_id, start_counter, lines

    def close(self) -> None:
        self._f.close()


def pg_connect(args):
    return psycopg.connect(
        host="127.0.0.1",
        port=args.pg_port,
        user="postgres",
        password="postgres",
        dbname=args.pg_db,
        autocommit=True,
    )


def read_start_state(pg, resp, table: str, counter_key: str):
    """PG `max(id)` and the Redis counter at traffic start (card NB-1
    Work 4: ids continue from the current state; both are recorded in
    the ledger header)."""
    with pg.cursor() as cur:
        cur.execute(f"SELECT max(id) FROM {table}")
        row = cur.fetchone()
    start_max_id = int(row[0]) if row and row[0] is not None else 0
    raw = resp.get(counter_key)
    start_counter = int(raw.decode()) if raw is not None else 0
    return start_max_id, start_counter


def percentile(sorted_vals: list, q: float) -> float:
    """Nearest-rank percentile (ms) over the sorted latencies."""
    if not sorted_vals:
        return 0.0
    k = max(1, math.ceil(q * len(sorted_vals)))
    return sorted_vals[k - 1]


def run_traffic(args, probe: bool) -> int:
    """The app-transaction loop; `probe` selects crash-exit-0 on the
    first connection-level failure instead of failing loudly."""
    pg = pg_connect(args)
    resp = RespConn("127.0.0.1", args.redis_port)
    qdrant = QdrantConn("127.0.0.1", args.qdrant_port)
    ledger = Ledger(args.ledger)
    start_max_id, start_counter = read_start_state(
        pg, resp, args.table, args.counter_key
    )
    ledger.header(start_max_id, start_counter)

    latencies = []
    done = 0
    started = time.perf_counter()
    for n in range(1, args.transactions + 1):
        tid = start_max_id + n
        bucket = tid % 16
        payload = f"p-{tid}"
        vector = vector_for(tid, args.dim)
        kind = "query" if (n % args.query_every == 0) else "write"
        legs = {"insert": False, "redis": False, "qdrant": False, "commit": False}
        t0 = time.perf_counter()
        try:
            with pg.cursor() as cur:
                cur.execute("BEGIN")
                cur.execute(
                    f"INSERT INTO {args.table} (id, bucket, payload)"
                    " VALUES (%s, %s, %s)",
                    (tid, bucket, payload),
                )
                legs["insert"] = True
            resp.incr(args.counter_key)
            legs["redis"] = True
            qdrant.upsert_wait(
                args.collection,
                {"id": tid, "vector": vector, "payload": {"bucket": bucket}},
            )
            legs["qdrant"] = True
            with pg.cursor() as cur:
                cur.execute("COMMIT")
            legs["commit"] = True
            if kind == "query":
                ids = qdrant.search(
                    args.collection, vector, args.join_limit, bucket
                )
                with pg.cursor() as cur:
                    cur.execute(
                        f"SELECT id, payload FROM {args.table} WHERE id = ANY(%s)",
                        (ids,),
                    )
                    cur.fetchall()
        except CONN_ERRORS as exc:
            # The transaction's evidence so far lands in the ledger
            # before any exit: the partial legs are exactly what the
            # verifier counts from.
            ledger.txn(tid, kind, legs)
            ledger.close()
            if probe:
                print(
                    f"probe-traffic: connection failure at transaction"
                    f" {tid} ({type(exc).__name__}: {exc}); ledger"
                    f" written, exiting 0",
                    file=sys.stderr,
                )
                return 0
            print(
                f"traffic: connection failure at transaction {tid}"
                f" ({type(exc).__name__}: {exc})",
                file=sys.stderr,
            )
            return 1
        latencies.append((time.perf_counter() - t0) * 1000.0)
        ledger.txn(tid, kind, legs)
        done = n
    wall = time.perf_counter() - started
    ledger.close()

    lat_sorted = sorted(latencies)
    metrics = {
        "transactions": done,
        "wall_s": wall,
        "ops_sec": (done / wall) if wall > 0.0 else 0.0,
        "p50_ms": percentile(lat_sorted, 0.50),
        "p99_ms": percentile(lat_sorted, 0.99),
    }
    print(json.dumps(metrics))
    return 0


def run_init(args) -> int:
    """Create the stack's schema: the PG table, the Redis counter
    reset to 0, and the Qdrant collection with its payload index."""
    pg = pg_connect(args)
    with pg.cursor() as cur:
        cur.execute(f"DROP TABLE IF EXISTS {args.table}")
        cur.execute(
            f"CREATE TABLE {args.table} ("
            "id BIGINT PRIMARY KEY, bucket INTEGER NOT NULL, payload TEXT NOT NULL)"
        )
    resp = RespConn("127.0.0.1", args.redis_port)
    resp.delete(args.counter_key)
    resp.set(args.counter_key, "0")
    qdrant = QdrantConn("127.0.0.1", args.qdrant_port)
    qdrant.recreate(
        args.collection, args.dim, args.hnsw_m, args.ef_construction, "bucket"
    )
    print(
        f"init: table {args.table}, counter {args.counter_key} = 0,"
        f" collection {args.collection} (dim {args.dim}, m {args.hnsw_m},"
        f" ef_construction {args.ef_construction}, payload index on bucket)"
    )
    return 0


def run_probe_verify(args) -> int:
    """Snapshot the post-restart state of all three systems, next to
    the ledger. Computes nothing: the rules live in the harness's
    composite-verify (card NB-1 Work 5)."""
    start_max_id, _start_counter, lines = Ledger.read(args.ledger)
    pg = pg_connect(args)
    with pg.cursor() as cur:
        cur.execute(f"SELECT id FROM {args.table} WHERE id > %s", (start_max_id,))
        pg_ids = sorted(int(row[0]) for row in cur.fetchall())
    resp = RespConn("127.0.0.1", args.redis_port)
    raw = resp.get(args.counter_key)
    counter = int(raw.decode()) if raw is not None else None
    qdrant = QdrantConn("127.0.0.1", args.qdrant_port)
    qdrant_ids = sorted(
        int(pid) for pid in qdrant.scroll_ids(args.collection) if pid > start_max_id
    )
    # the three snapshots, next to the ledger (card NB-1 Work 4:
    # probe-verify writes each as a JSON file next to the ledger)
    with open(f"{args.out_dir}/probe-pg.json", "w", encoding="utf-8") as f:
        json.dump({"ids": pg_ids}, f)
    with open(f"{args.out_dir}/probe-redis.json", "w", encoding="utf-8") as f:
        json.dump({"counter": counter}, f)
    with open(f"{args.out_dir}/probe-qdrant.json", "w", encoding="utf-8") as f:
        json.dump({"ids": qdrant_ids}, f)
    print(
        f"probe-verify: snapshots written to {args.out_dir}"
        f" (pg {len(pg_ids)} ids, counter {counter},"
        f" qdrant {len(qdrant_ids)} ids above {start_max_id})"
    )
    return 0


def main(argv) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="mode", required=True)

    def common(p):
        p.add_argument("--pg-port", type=int, required=True)
        p.add_argument("--redis-port", type=int, required=True)
        p.add_argument("--qdrant-port", type=int, required=True)
        p.add_argument("--pg-db", default="nbench")
        p.add_argument("--table", default="events")
        p.add_argument("--collection", default="nbench-comp")
        p.add_argument("--counter-key", default="nbench:comp:counter")

    p_init = sub.add_parser("init")
    common(p_init)
    p_init.add_argument("--dim", type=int, required=True)
    p_init.add_argument("--hnsw-m", type=int, required=True)
    p_init.add_argument("--ef-construction", type=int, required=True)

    for name in ("traffic", "probe-traffic"):
        p_run = sub.add_parser(name)
        common(p_run)
        p_run.add_argument("--transactions", type=int, required=True)
        p_run.add_argument("--dim", type=int, required=True)
        p_run.add_argument("--query-every", type=int, required=True)
        p_run.add_argument("--join-limit", type=int, required=True)
        p_run.add_argument("--ledger", required=True)

    p_verify = sub.add_parser("probe-verify")
    common(p_verify)
    p_verify.add_argument("--ledger", required=True)
    p_verify.add_argument("--out-dir", required=True)

    sub.add_parser("version")

    args = parser.parse_args(argv)
    if args.mode == "init":
        return run_init(args)
    if args.mode == "traffic":
        return run_traffic(args, probe=False)
    if args.mode == "probe-traffic":
        return run_traffic(args, probe=True)
    if args.mode == "probe-verify":
        return run_probe_verify(args)
    print(f"python {sys.version.split()[0]} / psycopg {psycopg.__version__}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
