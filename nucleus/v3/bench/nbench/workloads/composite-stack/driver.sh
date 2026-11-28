#!/usr/bin/env bash
# Driver for row composite-stack (card NB-1 Work 6): PG17 + Redis 7 +
# Qdrant as one stack behind the app-glue client
# (systems/compositeclient), ending in a crash-consistency probe.
#
# The stack's three systems. NB_CONTAINER/NB_PORT — the runner's env —
# refer to the row's FIRST system (compositepg17, port 5434); the
# other two ports and containers are fixed in their SystemDefs
# (src/rows.rs) and recorded in the row's provenance, so they are
# named here explicitly rather than derived.
#
# Modes:
#   init | reinit — create the schema: the PG `events` table, the
#       Redis counter (DEL + SET 0), the Qdrant collection
#       `nbench-comp` (HNSW m/ef_construction from the row's params,
#       payload index on `bucket`), and versions.txt (PG via psql
#       exec, Redis via redis-server exec, Qdrant via vec-qdrant-version,
#       the client via the container). Reinit is the same, per §5.2
#       fairness: each series starts from the same state.
#   cold | warmup | run — the app-transaction traffic mode; the client
#       prints its metrics JSON on stdout, teed into NB_LOG (that line
#       is what the harness parses — the row never writes NB_METRICS).
#   probe-traffic — the probe's traffic (the runner spawns this
#       without waiting); the client exits 0 on the first
#       connection-level failure, ledger written.
#   probe-verify — ONE path, documented here as the driver's choice:
#       the client's snapshot mode first (writes probe-pg.json /
#       probe-redis.json / probe-qdrant.json next to the ledger), then
#       the harness's composite-verify subcommand over the four files
#       (the rules live in Rust, never in the client).
#
# The probe ledger's name is fixed: the runner spawns probe-traffic
# with run index 0, so its log is probe-traffic-0.log and its ledger
# is probe-traffic-0.ledger.jsonl.
set -euo pipefail
. "${NB_HARNESS}/lib/nb-lib.sh"

PG_PORT=${NB_PORT:?}
REDIS_PORT=6381
QDRANT_PORT=6334
PG_C=${NB_CONTAINER:?}
REDIS_C=nbench-compositeredis7
IMG=nbench-compclient:local
COLLECTION=nbench-comp
PROBE_LEDGER=probe-traffic-0.ledger.jsonl

# One client invocation: pinned image, host network, the work dir
# bind-mounted at /out for the ledger and the probe snapshots, output
# teed to NB_LOG (card NB-1 Work 6).
client() {
  nb-podman run --rm --network host -v "${NB_OUT:?}":/out "$IMG" \
    python3 /app/app.py "$@" 2>&1 | tee "${NB_LOG:?}"
}

case ${NB_MODE:?} in
  init|reinit)
    client init \
      --pg-port "$PG_PORT" --redis-port "$REDIS_PORT" --qdrant-port "$QDRANT_PORT" \
      --pg-db "${NB_DB:?}" --table events --collection "$COLLECTION" \
      --dim "${NB_P_COMP_DIM:?}" \
      --hnsw-m "${NB_P_HNSW_M:?}" --ef-construction "${NB_P_EF_CONSTRUCTION:?}"
    {
      nb-podman exec "$PG_C" psql --version
      nb-podman exec "$REDIS_C" redis-server --version
      "${NB_BIN:?}" vec-qdrant-version --host 127.0.0.1 --port "$QDRANT_PORT"
      nb-podman run --rm --network host "$IMG" python3 /app/app.py version
    } > "${NB_OUT}/versions.txt" 2>&1
    ;;
  cold|warmup|run)
    # The runner's pass kind (cold/warmup/run) selects which execution
    # this is; the client's mode is always "traffic" (the app
    # transaction loop).
    client traffic \
      --pg-port "$PG_PORT" --redis-port "$REDIS_PORT" --qdrant-port "$QDRANT_PORT" \
      --pg-db "${NB_DB:?}" --table events --collection "$COLLECTION" \
      --transactions "${NB_P_COMP_TRANSACTIONS:?}" --dim "${NB_P_COMP_DIM:?}" \
      --query-every "${NB_P_QUERY_EVERY:?}" --join-limit "${NB_P_COMP_JOIN_LIMIT:?}" \
      --ledger "/out/$(basename "${NB_LOG%.log}.ledger.jsonl")"
    ;;
  probe-traffic)
    client probe-traffic \
      --pg-port "$PG_PORT" --redis-port "$REDIS_PORT" --qdrant-port "$QDRANT_PORT" \
      --pg-db "${NB_DB:?}" --table events --collection "$COLLECTION" \
      --transactions "${NB_P_COMP_TRANSACTIONS:?}" --dim "${NB_P_COMP_DIM:?}" \
      --query-every "${NB_P_QUERY_EVERY:?}" --join-limit "${NB_P_COMP_JOIN_LIMIT:?}" \
      --ledger "/out/$PROBE_LEDGER"
    ;;
  probe-verify)
    client probe-verify \
      --pg-port "$PG_PORT" --redis-port "$REDIS_PORT" --qdrant-port "$QDRANT_PORT" \
      --pg-db "${NB_DB:?}" --table events --collection "$COLLECTION" \
      --ledger "/out/$PROBE_LEDGER" --out-dir /out
    "${NB_BIN:?}" composite-verify \
      --ledger "${NB_OUT}/$PROBE_LEDGER" \
      --pg "${NB_OUT}/probe-pg.json" \
      --redis "${NB_OUT}/probe-redis.json" \
      --qdrant "${NB_OUT}/probe-qdrant.json" \
      2>&1 | tee -a "${NB_LOG:?}"
    ;;
  *)
    echo "unknown mode ${NB_MODE}" >&2; exit 2 ;;
esac
