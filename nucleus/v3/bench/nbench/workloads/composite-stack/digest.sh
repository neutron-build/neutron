#!/usr/bin/env bash
# Result-set digest for composite-stack (PLAN-v3 §5.2 rule 4): one
# hash over all three legs of the stack, labelled — the labels are
# what make a dropped leg checkable by inspection (card NB-1's
# DIGEST-LEG-MISSING mutant is caught by reading this script, not by
# the record-then-match protocol).
#
#   pg:    SELECT count(*), coalesce(sum(id),0) FROM events
#   redis: GET nbench:comp:counter
#   qdrant the collection's points_count
#
# Strict at init and final: the transaction stream is deterministic
# given the plan (ids continue from max(id), the LCG vectors are pure
# functions of the ids), so the final state is reproducible.
set -euo pipefail
. "${NB_HARNESS}/lib/nb-lib.sh"

# The psql exec talks over the container's local Unix socket (like
# oltp-sysbench-pg17's digest) at the configured port — the composite
# PG listens on 5434, so the socket is .s.PGSQL.5434 and psql needs
# -p; redis-cli and the Qdrant info name their ports explicitly (fixed
# in the SystemDefs).
REDIS_PORT=6381
QDRANT_PORT=6334
REDIS_C=nbench-compositeredis7

{
  printf 'pg:%s\n' \
    "$(nb-podman exec "${NB_CONTAINER:?}" psql -U postgres -d "${NB_DB:?}" -p "${NB_PORT:?}" -tA \
        -c "SELECT count(*), coalesce(sum(id),0) FROM events")"
  printf 'redis:%s\n' \
    "$(nb-podman exec "$REDIS_C" redis-cli -p "$REDIS_PORT" GET nbench:comp:counter)"
  printf 'qdrant:%s\n' \
    "$("${NB_BIN:?}" vec-qdrant-info --host 127.0.0.1 --port "$QDRANT_PORT" \
        --collection nbench-comp 2>/dev/null \
        | grep -o '"points_count":[0-9]*' | head -n 1)"
} | sha256sum | cut -d' ' -f1
