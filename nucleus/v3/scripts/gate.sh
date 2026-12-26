#!/usr/bin/env bash
# The full workspace gate (PLAN-v3 §7.4). Every card's last Acceptance line.
#
# Prints `STEP <name> EXIT=<n>` after each step and `GATE EXIT=<n>` last, and
# exits with that code. Orchestrators and gates read only the GATE line: a
# runner summary that says "pass" next to `GATE EXIT=1` is a failure (§7.6.4).
# Steps run even after a failure so one run reports every problem.
#
# One step can be skipped: enforcement-tests, the tooling self-tests, when the
# change under test leaves the tooling alone (enforcement_decision below). A
# skipped step prints `STEP enforcement-tests SKIPPED (...)`, which no reader
# takes for an `EXIT=` line, and never changes GATE EXIT. NV3_GATE_FULL set to
# anything non-empty runs every step; promote-pass.sh and CI set it.
set -uo pipefail
cd "$(dirname "$0")/.."

gate=0
step() {
  local name=$1
  shift
  "$@" 2>&1
  local rc=$?
  echo "STEP $name EXIT=$rc"
  [ "$rc" -eq 0 ] || gate=1
}

# ENF-FASTGATE-1 (the owner's 2026-11-27 yes, QUEUE head line): the
# enforcement suite tests the runner, merge and audit tooling, never engine
# code, and it is the slowest and flakiest step, so it runs only when the
# change under test touches what it tests: scripts/ and tools/, plus the three
# other files it copies from this tree (CORE_PATHS and the two READMEs), and
# every attribute file that can apply to one of them: the root, nucleus/,
# nucleus/v3/, docs/ and verdicts/ .gitattributes (those under scripts/ and
# tools/ are inside the list already). An attribute rewrites a tooling file's
# bytes in every fresh checkout without changing its blob (fresh-gate accepts
# an eol=crlf conversion), and a pass worktree keeps the old bytes of an
# unchanged blob, so only the card gate's fresh checkout runs the suite on
# them (verdict ENF-FASTGATE-1 R1).
# Every engine step below runs on every card. promote-pass.sh always runs it
# (NV3_GATE_FULL=1), once per pass, so a tooling regression still stops the
# scaffold from moving.
#
# The change under test is base...HEAD for each scaffold ref that exists
# (local and origin: two refs that disagree give the union, and an older ref
# only widens it), plus anything staged, unstaged or untracked (ignored files
# included) under those paths. The skip happens only when all of that was
# read and is empty: no NV3_GATE_FULL, no git state that hides changes
# (git-env.sh neutralises it and git_state_refuse names it), at least one ref
# resolved, every git call succeeded and wrote nothing on stderr. Anything
# else runs the suite, and the reason is printed above its STEP line. The
# decision is the exact word `skip` on stdout, never the absence of a reason,
# so a decision that dies part-way runs the suite.
#
# Read before any step runs, so nothing a step writes changes it. In a
# subshell, so git-env.sh's variables do not reach the steps.
tooling=(scripts tools CORE_PATHS docs/README.md verdicts/README.md ../../.gitattributes ../.gitattributes .gitattributes docs/.gitattributes verdicts/.gitattributes)
enforcement_decision() (
  full() { echo "$*"; exit 0; }
  [ -z "${NV3_GATE_FULL:-}" ] || full "NV3_GATE_FULL is set"
  # shellcheck source=git-env.sh
  . scripts/git-env.sh || full "cannot source scripts/git-env.sh"
  git_state_refuse --index >/dev/null || full "git state hides changes: ${GIT_STATE_PROBLEMS//$'\n'/; }"
  local found=0 ref mb out
  for ref in refs/heads/nucleus/v3-scaffold refs/remotes/origin/nucleus/v3-scaffold; do
    git show-ref -q --verify "$ref" || continue
    mb=$(git merge-base "$ref" HEAD) || full "no merge-base of $ref and HEAD"
    out=$(git diff --name-only --no-renames --no-relative --ignore-submodules=none "$mb" HEAD -- "${tooling[@]}") || full "git diff $mb HEAD failed"
    [ -z "$out" ] || full "the change touches the tooling: ${out//$'\n'/ }"
    found=1
  done
  [ "$found" -eq 1 ] || full "no nucleus/v3-scaffold ref to diff against"
  out=$(git diff --name-only --no-renames --no-relative --ignore-submodules=none HEAD -- "${tooling[@]}") || full "git diff HEAD failed"
  [ -z "$out" ] || full "uncommitted tooling changes: ${out//$'\n'/ }"
  out=$(git ls-files --others --full-name -- "${tooling[@]}") || full "git ls-files --others failed"
  [ -z "$out" ] || full "untracked tooling files: ${out//$'\n'/ }"
  echo skip
)
enf=$(enforcement_decision 2>&1) || enf="the decision failed (exit $?): $enf"
[[ $enf != *$'\n'skip ]] || enf="git wrote to stderr: ${enf%$'\n'skip}"

# SQL-RELBUILD-2: a release build of nucleus-sql under an address-space cap. No
# other step builds that crate in release, and from 2026-11-29 to 12-20 such a
# build took the whole machine's memory (over 32 GB, then swap) on a tree every
# other step passed: LLVM's inliner followed a recursive visitor family
# (verdict SQL-RELBUILD-1). The cap turns that into a red step. It is never
# raised for a red step: the cause is fixed in the crate. SQL-RELBUILD-1's
# #[inline(never)] on Expr::for_each covers two of the crate's three visitor
# cycles. The third is src/priv.rs's for_each_with_subqueries, which calls
# for_each_node, whose closure calls for_each_with_subqueries again: nothing
# but this step guards it, and the remedy to try is the same attribute on
# for_each_node.
#
# The crate's own release artifacts go first, so rustc runs for it even in a
# warm target directory. rc=0 alone proves nothing: the step reads the rustc
# line of cargo's -v output, and the last opt-level there (the one rustc
# obeys) must be 3, since lower levels build the defect without trouble. The
# body is a subshell, so the cap ends with this step. The output is read from
# here-strings, never piped into grep -q (pipefail). Every release build of
# this crate by hand runs under the same cap and a timeout.
relbuild() (
  local out rc levels why
  ulimit -v 10485760 || { echo "relbuild: FAIL: cannot set the memory cap, so nothing was built"; return 1; }
  cargo clean -p nucleus-sql --release || { echo "relbuild: FAIL: cargo clean failed, so nothing was built"; return 1; }
  out=$(CARGO_TERM_COLOR=never CARGO_BUILD_JOBS=4 timeout 300 cargo build --release -p nucleus-sql -v 2>&1)
  rc=$?
  levels=$(awk '/^ *Running `.*--crate-name nucleus_sql / { l = "none"; for (i = 1; i <= NF; i++) if (match($i, /opt-level=[0-9a-z]+/)) l = substr($i, RSTART + 10, RLENGTH - 10); print l }' <<<"$out" | sort -u)
  if [ "$rc" -eq 124 ]; then
    why="timed out after 300 s: a loaded host or a slow build, not shown to be the memory defect"
  elif [ "$rc" -ne 0 ] && grep -qiE 'out of memory|memory allocation of [0-9]+ bytes failed|cannot allocate memory' <<<"$out"; then
    why="out of memory under the 10 GiB cap: do not raise it, fix the crate (verdict SQL-RELBUILD-1)"
  elif [ "$rc" -ne 0 ]; then
    why="the build failed"
  elif [ -z "$levels" ]; then
    why="rustc did not run for nucleus-sql, so nothing was checked"
  elif [ "$levels" != 3 ]; then
    why="built at opt-level ${levels//$'\n'/ and }, not 3: an override in a profile, the environment or rustflags hides the defect"
  elif ! grep -q '^ *Finished ' <<<"$out"; then
    why="cargo did not report a finished build"
  else
    echo "relbuild: nucleus-sql built in release at opt-level 3 under ulimit -v 10485760"
    return 0
  fi
  tail -n 20 <<<"$out"
  echo "relbuild: FAIL (rc=$rc): $why"
  return 1
)

# The crates that must build for the browser (PLAN-v3 §1.6). A crate is added
# here by the card that makes it wasm-safe.
wasm_crates=(-p nucleus-env -p nucleus-store -p nucleus-sql -p nucleus-exec -p nucleus-txn -p nucleus-mem)

# TOOL-GATE-PAR-1: tools/run_tests.py runs what `cargo test -q --workspace` runs,
# the test binaries side by side, and fails unless each one of cargo's own list
# gave a whole green result. The four steps after it need no test's result, so
# they run beside it, one after another, their output held back and printed in
# its old place. The plan comes first: it builds the tests and is all of the test
# step that needs cargo's build lock before the doc tests, so clippy cannot make
# the tests wait. Without a whole plan step test is red. relbuild stays behind
# the tests: its 300 s limit would count their load.
beside() {
  gate=0
  step clippy cargo clippy -q --workspace --all-targets -- -D warnings
  step fmt cargo fmt --all -- --check
  step deny cargo deny --log-level error check
  step wasm32 cargo build -q --target wasm32-unknown-unknown "${wasm_crates[@]}"
  exit "$gate"
}
held=$(mktemp -d)  # if this fails, there is no plan, and wait and cat are red too
python3 -I -B tools/run_tests.py --plan "$held" 2>&1
beside >"$held/beside" 2>&1 &
beside_pid=$!
step test python3 -I -B tools/run_tests.py --run "$held"
wait "$beside_pid" || gate=1
cat "$held/beside" || gate=1
rm -rf "$held"
step relbuild relbuild
step core-paths-selftest bash scripts/check-core-paths.sh --self-test
if [ "$enf" = skip ]; then
  echo "STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)"
else
  echo "gate: enforcement-tests runs: ${enf//$'\n'/; }"
  step enforcement-tests bash scripts/test-enforcement.sh
fi
# The API-surface lint's own test runs on every card (A-1a-B-F2). It is not a
# row of the suite above, which runs only for a tooling change: the lint
# guards engine code, and its inputs include xtask/ (its parser, outside that
# change list) and the layout of crates/, which any card can change. It is
# fast and deterministic: fixtures in a temp directory, no git, no container.
step api-surface-selftest bash scripts/check-api-surface.sh --self-test
step api-surface bash scripts/check-api-surface.sh
echo "GATE EXIT=$gate"
exit "$gate"
