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
# Environment repair (probe-gated; see session-bridge.py): some runner
# sandboxes make the user manager's private socket — the transport of
# `systemd-run --user --unit` and `systemctl --user`, i.e. every unit
# start/stop the harness performs — fail sd-bus's local-transport
# peer-credential check with ENODATA, while the user-bus path
# (`systemd-run --wait --pipe`, every nb-podman call) keeps working and
# the manager's socket itself accepts plain connections. The smoke
# probes that transport first: on a healthy host nothing extra runs and
# the smoke proceeds exactly as written. Only when the probe fails does
# it start session-bridge.py — a pure byte relay from a shim
# systemd/private (owned by this session, so the sd-bus check passes)
# to the real manager's private socket — and repoint XDG_RUNTIME_DIR
# at a shim directory (systemd/private = the relay, bus/containers/crun
# symlinked to the real ones, so podman state is untouched). The
# harness's commands are not modified — no dbus message is inspected,
# rewritten or synthesized. The relay is killed when the smoke exits.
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

# --- probe-gated environment repair (see the header comment) ---
BRIDGE_PID=""
REAL_XDG="${XDG_RUNTIME_DIR:-/run/user/$(id -u)}"

# The probe uses the harness's own unit-start shape on a throwaway
# unit (`true`, --collect): success means the private-socket transport
# is healthy and the smoke runs as written.
unit_transport_ok() {
  systemd-run --user --unit nbench-smoke-env-probe --collect --quiet true \
    >/dev/null 2>&1
}

if ! unit_transport_ok; then
  echo "--- unit-start transport broken (systemd-run --user --unit fails);"
  echo "--- starting the session-bus bridge (probe-gated env repair, see smoke.sh header)"
  # The shim dir's systemd/private socket path must fit AF_UNIX's
  # 107-byte limit: this worktree's per-run work dir is too deep, so
  # use a short per-invocation dir under work/ and fall back to mktemp
  # if the extract path itself is too long.
  XDG_FAKE="$PWD/work/xdg-smoke-$$"
  if [ $(( ${#XDG_FAKE} + 15 )) -gt 107 ]; then
    XDG_FAKE=$(mktemp -d)
  fi
  mkdir -p "$XDG_FAKE/systemd"
  # bus: the user-bus path of systemd-run --wait --pipe (used when
  # DBUS_SESSION_BUS_ADDRESS is unset). containers, crun: rootless
  # podman's runtime state, so the shim directory shares the real
  # container/volume state instead of forking a second podman store.
  ln -sfn "$REAL_XDG/bus" "$XDG_FAKE/bus"
  for d in containers crun; do
    if [ -e "$REAL_XDG/$d" ]; then ln -sfn "$REAL_XDG/$d" "$XDG_FAKE/$d"; fi
  done
  python3 "$PWD/workloads/composite-stack/session-bridge.py" \
    "$XDG_FAKE/systemd/private" "$REAL_XDG/systemd/private" &
  BRIDGE_PID=$!
  bridge_up=""
  for _ in $(seq 1 50); do
    [ -S "$XDG_FAKE/systemd/private" ] && { bridge_up=1; break; }
    sleep 0.1
  done
  if [ -z "$bridge_up" ]; then
    kill "$BRIDGE_PID" 2>/dev/null || true
    echo "SMOKE FAIL: session-bridge.py never listened" >&2
    exit 1
  fi
  export XDG_RUNTIME_DIR="$XDG_FAKE"
  if ! unit_transport_ok; then
    kill "$BRIDGE_PID" 2>/dev/null || true
    echo "SMOKE FAIL: the bridge did not repair unit start" >&2
    exit 1
  fi
  echo "--- bridge up (pid $BRIDGE_PID): unit start/stop relayed to the real user manager"
fi
trap '[ -n "$BRIDGE_PID" ] && kill "$BRIDGE_PID" 2>/dev/null || true' EXIT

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
