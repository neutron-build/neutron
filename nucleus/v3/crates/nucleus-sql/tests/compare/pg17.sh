#!/usr/bin/env bash
# pg17.sh: SQL on standard input, what psql prints on standard output, from the pinned 17.11.
# The harness starts it (NUCLEUS_COMPARE_PG). The container is gone when the input ends.
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
podman=${NB_PODMAN:-$here/../../../../bench/nbench/bin/nb-podman}
image=docker.io/library/postgres@sha256:2d2b8998d31037bf721cfdf764d76ba74171b4fab3431b7f72c27c56ddbdf9e3
# shellcheck disable=SC2016 # the container's shell expands it
inside='set -e
initdb -D /tmp/pg -U postgres --auth=trust --encoding=UTF8 --locale=C >/dev/null
pg_ctl -D /tmp/pg -o "-c listen_addresses= -k /tmp -c log_min_messages=panic -c fsync=off -c timezone=UTC" -w start >/dev/null
exec timeout $LIMIT psql -h /tmp -U postgres -X -q -A -t -P null=$(printf "\025") -P fieldsep=$(printf "\037") \
  -P recordsep=$(printf "\036") -v VERBOSITY=terse -v ON_ERROR_STOP=0 \
  -c "SET client_min_messages = error" -c "SET statement_timeout = \"60s\"" -f - 2>/dev/null'
exec "$podman" run --rm -i -e "LIMIT=${NUCLEUS_COMPARE_LIMIT:-1500}" --name "${NUCLEUS_COMPARE_NAME:-nucleus-compare}-$$" \
  --memory=6g --memory-swap=6g --pids-limit=200 --network=none --user postgres "$image" bash -c "$inside"
