#!/usr/bin/env bash
# composite-stack smoke (card NB-1 Acceptance): one tiny tagged-smoke
# run of the whole row — the stack started, init/reinit digests
# recorded, one cold and one warm traffic pass, one crash probe —
# then structural checks only. NOT a measurement (tag smoke; §7.7.3
# item 5): no number this run produces is ever reported as one.
#
# The client image's first build and any first-time container pulls
# happen BEFORE the run's clock and are recorded (card NB-1 Limits:
# the smoke pass is sized to finish under five minutes on a warm
# cache, with first-time fetches outside it).
#
# This script runs on a real host: the gate runs it plainly on a fresh
# clone of the pinned commit (card NB-1 Host smoke; Opus ruling
# ruling-NB-containment.md, 2026-11-27) — a worker sandbox cannot
# start the real rows, and no relay or re-exec may bridge that
# boundary. It therefore performs no environment repair of its own:
# plain build, cleanup, run, report, assert.
set -euo pipefail
cd "$(dirname "$0")/../.."

ROOT=$(cd ../.. && pwd)
cargo build -q --manifest-path "$ROOT/Cargo.toml" -p nbench

BIN="${CARGO_TARGET_DIR:-$ROOT/target}/debug/nbench"
if [ ! -x "$BIN" ]; then
  BIN="$ROOT/target/debug/nbench"
fi
if [ ! -x "$BIN" ]; then
  echo "nbench binary not found (looked at \$CARGO_TARGET_DIR and $ROOT/target)" >&2
  exit 1
fi

export NBENCH_ROOT="$PWD"
# drivers and prepare scripts call nb-podman from PATH (the runner
# prepends bin/ for its own invocations; the smoke does the same)
export PATH="$PWD/bin:$PATH"
DATE=$(date -u +%F)
WORK="$PWD/work/$DATE/composite-stack-smoke"
mkdir -p "$WORK"

echo "--- cleanup any previous nbench servers"
"$BIN" cleanup

echo "--- build the client image (first build and pulls before the clock)"
prepare_start=$(date +%s)
NB_HARNESS="$PWD" NB_OUT="$WORK" bash workloads/composite-stack/prepare.sh
build_s=$(( $(date +%s) - prepare_start ))
echo "client image ready in ${build_s}s (log: $WORK/prepare.log)"

run_start=$(date +%s)
echo "--- run the tiny row (one cold + one warm pass, one crash probe)"
"$BIN" run composite-stack --tag smoke \
  --set runs=1 --set cold_runs=1 --set warmup_runs=0 \
  --set comp_transactions=200 --set comp_dim=8 --set query_every=10 \
  --set comp_crash_delay_s=3

echo "--- generate the report"
"$BIN" report --tag smoke

REPORT="results/smoke/$DATE/REPORT.md"
RESULTS="results/smoke/$DATE/composite-stack.smoke.json"
fail() { echo "SMOKE FAIL: $*" >&2; exit 1; }

for f in "$REPORT" "$RESULTS"; do
  [ -s "$f" ] || fail "$f missing or empty"
done
grep -q "composite-stack" "$REPORT" || fail "row missing from report"
grep -q '"voided":false' "$RESULTS" || fail "run was voided"
grep -q '"match":true' "$RESULTS" || fail "init digest did not match/record"
# the results JSON must hold a probe execution with a violations number
grep -q '"violations":[0-9]' "$RESULTS" || fail "no probe execution with a violations number"

run_s=$(( $(date +%s) - run_start ))
echo "COMPOSITE SMOKE OK (client build ${build_s}s, run wall ${run_s}s — smoke, not a measurement)"
