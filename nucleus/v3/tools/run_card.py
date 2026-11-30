#!/usr/bin/env python3
"""Run one nucleus v3 task card on GLM (opencode headless) in an isolated worktree, gate it, log it.

Usage: nucleus/v3/tools/run_card.py nucleus/v3/cards/<id>.local.md [--base <branch>] [--effort high|max]
       [--attempts 3] [--model zai-coding-plan/glm-5.3] [--keep [--trust-existing]]

Flow: worktree on branch card/v3-<id> from --base -> copy card + worker prompt in (they are local-only)
-> opencode v2 `run --standalone`, cwd = worktree, stdin closed (denied: rm, sudo, curl, wget, brew, git push/reset/checkout/stash, git fetch/pull/tag/reflog/fast-import, history rewrites, git-state edits, git global options and their GIT_DIR/GIT_WORK_TREE/GIT_COMMON_DIR/GIT_CONFIG* environment forms) -> scope guard (only the
card's "Touch only" globs; a committed gitlink, mode 160000, is refused before the first status or
diff of every check, which would otherwise run a filter in the nested .git a worker writes under it,
outside the container — X-6-F1-F1-F2-F1-F2 rework R3) -> acceptance commands -> up to N attempts with
failure output fed back ->
RUNLOG row. Every attempt first checks free disk. Every git call runs with replace refs, grafts,
fsmonitor, the commit-graph and the untracked cache off (GIT_ENV), and a repository carrying them (a
commit-graph that fails verification, a command-line -c turning a cache back on), a shallow one, one
with alternates, or index entries marked assume-unchanged or skip-worktree, is refused: before the
first attempt, and by every scope check (git_state_problems). Probed and inert (X-6-F1-F2-F3):
alternates beyond their commit-graph (objects are addressed by hash), and core.ignoreStat (it acts
only through the assume-unchanged bit, which is refused). Settings that reshape diff and status
output (X-6-F1-F2-F2-F1) are beaten by flags on every listing (--no-relative,
--ignore-submodules=none, --untracked-files=all); untracked files hidden by an exclude source are
listed anyway unless a tracked .gitignore at or above them hides them (worktree_changes);
core.trustctime / core.checkStat are put back to git's defaults (GIT_ENV) and refused when set
otherwise, since a same-size edit with its mtime restored passes their stat check; core.ignoreCase
is put back to false (it drops untracked case variants of tracked files) and a -c beating that is
refused; and a clean filter on a tracked path is refused (it can turn a same-size edit back into
the index blob, past status and diff). Probed and inert there: colour and diff-prefix keys, rename
and quotePath keys (listings are -z --no-renames), status.relativePaths, log.showSignature (extra
lines fail closed), core.fileMode, merge.renames / merge.directoryRenames, textconv.
A forged object (a loose file or pack .idx offset that returns another object's bytes) is refused by
verify_objects, which re-hashes every commit and tree a range read depends on (X-6-F1-F2-F3-F1).
Nothing is merged here: a gate writes verdicts/<id>.md and scripts/merge-card.sh merges (PLAN-v3 §7.3,
§7.6).

Every run appends a start and an end record to the card's trust ledger, cards/logs/<id>.ledger.jsonl,
outside the worktree (worker_commits()); the end is written on every exit, after the opencode child
and its whole container are dead (kill_child; X-6-F1-F1-F2-F1). A commit made while a worker ran never vouches for verdicts/<id>.md. A fresh run moves the
old ledger aside; --keep on a worktree with no ledger whose branch has a verdict commit refuses to start
unless --trust-existing records that the operator inspected it. Ranges are keyed on commit ids, so a
rebase or amend between runs gives a forged commit a new id in no range: --keep refuses a branch where
a closed range's end is no longer an ancestor of HEAD (ledger_rewritten), unless --trust-existing,
after the operator inspected the rewritten branch, moves the ledger aside and starts a new one trusting
HEAD as is. An intact ledger is never overridden. A killed attempt's tokens count.

Inside and outside the container (CONTAIN): opencode and each Acceptance command run in a PID namespace
of their own, each with a fresh TMPDIR, and everything they start dies with that namespace before this
runner reads the branch or writes an end record. So worker-written code an Acceptance command runs (a
test, a build script) cannot outlive its line (X-6-F1-F1-F2-F1-F1). This runner and its git checks run
outside. A namespace contains processes, not their effects, so the container also masks what a
same-uid worker could reach outside it (X-6-F1-F1-F2-F1-F2): the runtime dir /run/user/<uid> (the user
manager's bus: `systemd-run --user` from inside cannot reach it, measured by a connect-only probe),
~/.ssh and cards/logs are covered read-only or hidden, $HOME is read-only with the worktree, the
common git dir's object and card-ref stores (objects/, refs/heads/card/, logs/), the worktree's own
gitdir, TARGET_DIR/<id>, ~/.cargo/registry, ~/.cargo/git, opencode's data dir and the per-run TMPDIR
bound back writable (rework R2: a whole writable common git dir ran worker-planted config filters, a
post-checkout hook and a repointed .git file in this runner's own git, outside every container; only
objects, refs/heads/card and logs stay writable now — a commit still lands, and no ref outside the
card branches' directory can be written from inside (rework R7) — but a file in the writable paths can
still be a symbolic ref: inside git it goes nowhere a plain ref could not, while outside git writes
through it, so any symref under refs/heads — a symlink named as a ref included, which for-each-ref
never lists but git resolves and follows the same way (rework R10) — and any worktree HEAD that is
not the card branch, or is itself a symlink, is
refused before every outside git call of this runner that could follow one — worktree add -B at the
start included, and again after every attempt and at the final check, which fails the run (rework
R9) — and the worktree's .git gitfile,
its gitdir's commondir and gitdir files, and opencode's bin, whose rg an uncontained opencode would
run, are bound read-only after the writable loop). The setup shell re-enters its cwd (cd -P) after
the masks, so the inherited cwd cannot stay on the mount underneath the read-only bind of $HOME and
write through it with .. (rework R1: a passing Acceptance line wrote ~/.cache that way). The named
costs of the allow-list: `git branch -D` (packed-refs.lock) and `git worktree add` from inside a
container fail, loudly, and since rework R7 so does every ref write outside refs/heads/card. A
`Container: podman` card line opts one card out of the
runtime-dir mask only (the owner's approval is podman-only), and the run's output says so. The
runner's own `unshare` and `git` (and the setup shell's `mount`) are absolute paths from
os.confstr("CS_PATH"), never PATH, so a file planted in a PATH directory cannot switch containment off
or become the runner's git; each is refused by name if missing, never fallen back from.

What stays reachable or writable from inside, measured, not assumed (X-6-F1-F1-F2-F1-F2 Work 6 and
its rework; the card's RESULT has the commands): loopback TCP (the worker needs the network for its
provider, and a network namespace is a separate design) — 127.0.0.1:22, :3773 (T3), :33161
(cloudflared) and :41429 answered a connect-only probe from inside a masked container, and T3 Code's
unauthenticated `opencode serve` on 127.0.0.1:42653 accepts connections while it runs: a request
could run a shell outside, and no mount closes it (the owner sets its password or accepts this;
verdict X-6-F1-F1-F2-F1-F2 residuals); abstract unix sockets, which live
in the shared network namespace (measured: names under /proc/net/unix answer or refuse on their own,
one X socket answered); /tmp and every path not under $HOME or /run/user/<uid> (same-uid files there
stay as they are); the system instance's sockets under /run/systemd (its bus refuses a non-root peer);
objects in the common git dir and refs under refs/heads/card — the card branches' directory,
created runner-side when every card ref is packed, so a worker's commit still lands — which the
existing scope, ref and object checks judge afterwards (rework R2 leaves the object store open on
purpose: a commit must land), though other card/* branches under it stay writable, a spoil another
card's run answers for with its pinned verdict commit ids, not a code run here; every other ref,
the scaffold's and refs/heads/main included, is read-only inside (rework R7: a writable refs/ let a
worker fast-forward nucleus/v3-scaffold to its own commit-tree commit, pass, and point the next
gate's fresh-checkout extract at its script, so the allow-list names the card branches' directory,
not refs/), and a symbolic ref planted in the writable card/ directory, or in the worktree's own
HEAD — the symlink form included: for-each-ref never lists one, but git follows it on read and
write, so the ref store is also walked on disk and a symlink of the worktree's HEAD file itself is
refused too (rework R10) — reaches no protected ref through this runner either: symref_problems and head_symref_problem
refuse both before any outside git call that could follow one — at the start, before worktree add
-B, which the verdict measured writing the scaffold through such a plant; after every attempt; at
the final check, which fails the run; and before the end record's read of HEAD (rework R9; the
gate's own commit still needs its own check, which is the orchestrator's to add, per the verdict); and
~/.cargo/registry, a planting route the card itself mandated (measured in a private CARGO_HOME: a
build.rs dropped into an extracted crate runs under any cargo build outside a container; closing it
is the owner's call). The
runtime dir and ~/.ssh are hidden by an empty tmpfs: the mountpoint itself stays writable, its
contents — the bus, the sway and ssh sockets, the keys — are unreachable.

What a contained command cannot do: start a real NBench row. `systemctl --user` and `systemd-run --user
--unit ...` fail inside a PID namespace (`Failed to connect to user scope bus via local transport: No
data available`: systemd refuses a peer whose PID it cannot see), while `systemd-run --user --wait --pipe`
works, so NBench's `unit_start` and `unit_stop` cannot start a competitor server from a contained line,
and they fail loudly. No waiting or ready card's Acceptance starts a real row (checked against every card
QUEUE lists as live, X-6-F1-F1-F2-F1-F1 Work 4; every card that does is merged). A card that needs one
must ask: there is no exemption here.

v3 rules on top of v2: the last Acceptance command must be the full gate (`scripts/gate.sh`),
whose pass requires a literal `GATE EXIT=0` line, not just exit code 0 (§7.6.4); a passing
line that says `cargo test` fails unless a test passed in its output or the line takes cargo's
stdout itself (no_tests_ran, TOOL-LISTLINE-1); workers may
not touch docs/, cards/, tools/, scripts/, verdicts/, CORE_PATHS, or anything in nucleus/v2.
This runner does not run that last line (ENF-FASTGATE-1): the result records `"gate": "deferred"`,
and `pass` means scope, ledger and every other Acceptance line. The gate session's fresh-gate.sh
run is the card's full gate, and promote-pass.sh runs another before the scaffold moves.
"""
import argparse
import fnmatch
import json
import os
import pathlib
import re
import select
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import uuid

V3 = pathlib.Path(__file__).resolve().parent.parent
ROOT = V3.parent.parent
CARDS = V3 / "cards"
# Under ~/.cache, not /tmp: a reboot wipes /tmp and with it any uncommitted card work.
WT_ROOT = pathlib.Path.home() / ".cache" / "nv3-cards"
TARGET_DIR = pathlib.Path.home() / ".cache" / "nv3-target"
MIN_FREE_GB = 10
# Attempt timing, in seconds; module constants so the e2e scenarios can shrink them.
NO_OUTPUT_S = 600  # a log still empty after this is a provider stall: restart opencode
STALL_S = 30 * 60  # a log silent for this long: kill the attempt
ATTEMPT_S = 60 * 60  # an attempt running this long: kill it
POLL_S = 5
ACCEPT_S = 60 * 60  # one Acceptance command running this long: end its container and stop the run
# The container opencode and each Acceptance command run in (X-6-F1-F1-F2-F1,
# verdict X-6-F1-F1-F2 R1; Acceptance: X-6-F1-F1-F2-F1-F1; the two-stage form and
# the masks: X-6-F1-F1-F2-F1-F2). opencode 2.2.5 starts each shell tool command
# detached, in a new session, so no process group holds them: a forge left in a
# tool shell landed after the group kill. A PID namespace does: when its init
# dies the kernel SIGKILLs every member and waits for them, whatever session they
# moved to. opencode is that init.
# Why this and not the card's other candidates: a cgroup scope needs systemd-run,
# which leaves this session's NoNewPrivs (the verdict rules it out), and
# PR_SET_CHILD_SUBREAPER needs a process walk, which this runner does not do.
# --mount-proc: without a private /proc the worker reads the host's process table
# and, being the same uid, can open other processes' /proc/<pid>/mem. A nested
# user namespace cannot unmount this one either (EINVAL, measured).
# --kill-child: unshare's death kills the init even if the init left unshare's
# process group, so kill_child's killpg reaches the namespace either way.
# Measured under this mapping (the card's RESULT has the commands): git commits,
# ~/.cargo and the target dir stay owned by the real uid, the network is the
# host's (no --net), and the worker holds no capabilities (CapEff 0). opencode as
# init ignores `kill -9 1` from inside and reaps no orphans; their zombies go with
# the namespace.
#
# The two-stage form (X-6-F1-F1-F2-F1-F2 Work 1), plain shell, no compiled helper,
# every line inspectable in CONTAIN_SETUP below:
#   stage 1  unshare --user --map-current-user --pid --fork --kill-child --mount-proc
#   stage 2  unshare --user --map-root-user --mount --propagation slave, in a shell
#   stage 3  unshare --user --map-user=$uid --map-group=$gid, in the same shell
# Why two stages: `--map-current-user` drops capabilities at exec — the exec'd
# shell is uid 1000 in the namespace, not 0, so it cannot mount anything (that is
# measured: the probe's first form failed with "must be superuser to use mount").
# Stage 2 maps the current user to root *of a new user namespace* (still the real
# uid outside), which keeps CAP_SYS_ADMIN over the new mount namespace across
# exec: enough to run the mounts below, and nothing more, since capabilities in a
# user namespace govern that namespace only. The mounts must exist before stage 3,
# which moves to a namespace mapping that uid to itself, so the payload is uid
# 1000 in it and drops every capability at exec (CapEff 0, measured), while the
# files it writes carry the real uid. The mount(8) binary is setuid root, but
# these sessions run with NoNewPrivs set, so that bit is inert: the mounts live on
# the user-namespace capability alone.
# --propagation slave on stage 2: the host's / is shared, so without detaching,
# stage 2's mounts would propagate back onto the host (measured: they do not; the
# host's /run/user/<uid> keeps its sockets through every run).
# What the payload cannot do about the masks, measured (spike, card Work 1):
# umount2 direct -> EPERM (no capabilities); umount2 after unshare(CLONE_NEWUSER|
# CLONE_NEWNS) -> EINVAL, mounts copied into a less-privileged namespace are
# locked; mounting a fresh tmpfs over a masked path inside a nested namespace
# only stacks in that namespace's private copy — it can hide more, never reveal.
# The masks (Work 2 and 3): $HOME is bound read-only with the writable exceptions
# bound back from a private read-write view of $HOME taken before the read-only
# bind (bind mounts inherit the source's flags, so the exceptions cannot bind
# from the masked view); /run/user/<uid> and ~/.ssh are covered by an empty
# tmpfs; cards/logs (the ledger) is bound read-only on its own, so the mask holds
# even where CARDS is repointed outside $HOME. The attempt log is written by the
# runner through its own descriptor (the _relay thread), never by the worker.
# The git exceptions are an allow-list (rework R2): a whole writable common git
# dir ran worker-planted filters, hooks and a repointed .git in the runner's own
# git, so only objects/, logs/ and refs/heads/card — the card branches'
# directory, not refs/ (rework R7: a writable refs/ let a worker fast-forward
# the scaffold and point the next gate's extract at its own commit) — plus the
# worktree's own gitdir are bound back writable, and NV3_RO_AFTER (wt/.git, its
# gitdir's commondir and gitdir
# files, opencode's bin) is bound read-only after the writable loop — a later
# bind stacks on top, so it narrows the exceptions instead of being covered by
# them, and `test -e` (not -d) admits the .git gitfile, a file.
# The cwd re-entry (rework R1): Popen(cwd=wt) sets the cwd before stage 2's
# mounts, so without the cd below the payload's cwd stays on the mount
# underneath the read-only bind, and .. from it reaches every directory below
# $HOME's mountpoint no exception covers (the real worktree's .. is
# ~/.cache/nv3-cards, measured: a passing Acceptance line wrote there). cd -P
# re-resolves $PWD through the masked view after every mask is in place, moving
# the cwd onto the mounts (an absolute path, /proc/*/cwd included, always
# re-walked the mount table and was already safe; the relative route was not).
# A container started inside an already-masked container cannot take that private
# view (a locked read-only mount refuses the bind), so it masks everything the
# outer one left writable and skips the exceptions it can no longer grant:
# nesting hides further, never reveals (the suite's nested row and its own run
# under the gate's container prove it), and a $HOME that is writable but
# unbindable is a refusal (exit 94), never an unmasked run.
# Fail closed: `set -eu`, and any mount that fails ends the container before the
# payload runs (an unshare exit with no probe output is a refusal, not a run).
# The runner's own binaries come from the trusted path, not PATH (Work 4):
# os.confstr("CS_PATH") is where a POSIX shell looks when PATH is unset, and its
# directories are root-owned, so a same-uid worker cannot plant there. A file
# planted in a PATH directory (~/.cargo/bin and ~/.local/bin are on the
# Acceptance PATH) cannot become this runner's unshare — which would switch
# containment off — or its git, which runs outside every container (verdict
# X-6-F1-F1-F2-F1 F2 measured exactly that with the suite's no-op shim: pass
# true, forge landed). Missing means a named refusal, never a PATH fallback.
CS_PATH = os.confstr("CS_PATH") or "/bin:/usr/bin"


def trusted_bin(name):
    """The first executable file named `name` directly inside a CS_PATH directory,
    as an absolute path, or None when no such file exists. CS_PATH's directories
    are root-owned, so what this returns is not a same-uid worker's to replace."""
    for d in CS_PATH.split(os.pathsep):
        p = pathlib.Path(d) / name
        if p.is_file() and os.access(p, os.X_OK):
            return str(p)
    return None


# The suite's seam (Work 4): its driver repoints UNSHARE at its shim and every
# spawn follows (contain_argv and mask_env read it at call time), as its driver
# already repoints CARDS. GIT, MOUNT and UMOUNT have no seam: nothing fakes them.
UNSHARE = trusted_bin("unshare")  # starts every container, and each stage inside it
GIT = trusted_bin("git")  # every git call of this runner, outside the containers
MOUNT = trusted_bin("mount")  # the container's setup shell mounts with it
UMOUNT = trusted_bin("umount")  # ... and drops the private read-write view with it

# The setup script the container's stages run, verbatim: stage 2's shell (root of
# the inner user namespace, CAP_SYS_ADMIN over the new mount namespace) applies
# the masks and then execs stage 3, which drops capabilities at exec. All values
# come from the NV3_* environment the runner sets (mask_env); the script embeds
# no paths, so the same text serves every container, and every binary it runs is
# an absolute trusted path carried in that environment — mount and umount hold
# the capability over the mount namespace, so a planted one on PATH must never
# run here. fresh-gate.sh carries a copy that a suite row compares against this
# one. Every directory it touches is runner-created (the alt dir by
# spawn_contained, under the container's own TMPDIR), and a word containing
# whitespace would break the for-loops; none of the runner's constants has one.
CONTAIN_SETUP = """set -eu
test -n "${HOME:-}" || exit 91
alt=${TMPDIR:-/tmp}/nv3-alt
test -d "$HOME" || exit 92
test -d "$alt" || exit 93
altok=0
if "$NV3_MOUNT" --bind "$HOME" "$alt" 2>/dev/null; then
  altok=1
  "$NV3_MOUNT" --bind "$HOME" "$HOME"
  "$NV3_MOUNT" -o remount,bind,ro -- "$HOME"
else
  ( : >"$HOME/.nv3-mount-refused" ) 2>/dev/null && exit 94
fi
for d in ${NV3_RO:-}; do
  test -n "$d" || continue
  test -d "$d" || continue
  "$NV3_MOUNT" --bind "$d" "$d"
  "$NV3_MOUNT" -o remount,bind,ro -- "$d"
done
for d in ${NV3_HIDE:-}; do
  test -n "$d" || continue
  test -d "$d" || continue
  "$NV3_MOUNT" -t tmpfs tmpfs -- "$d"
done
for d in ${NV3_RW:-}; do
  test -n "$d" || continue
  test -d "$d" || continue
  case "$d" in
    "$HOME"/*) if [ "$altok" = 1 ]; then "$NV3_MOUNT" --bind "$alt/${d#"$HOME"/}" "$d"; fi ;;
  esac
done
for d in ${NV3_RO_AFTER:-}; do
  test -n "$d" || continue
  test -e "$d" || continue
  "$NV3_MOUNT" --bind "$d" "$d"
  "$NV3_MOUNT" -o remount,bind,ro -- "$d"
done
cd -P -- "$PWD"
if [ "$altok" = 1 ]; then "$NV3_UMOUNT" -- "$alt"; fi
exec "$NV3_UNSHARE" --user --map-user="$NV3_UID" --map-group="$NV3_GID" -- "$@"
"""


def contain_argv():
    """The argv prefix that starts a container: stage 1's unshare plus the flags,
    then the plain-shell stage shells, whose "$@" is the payload. Read at call
    time so the suite's seam (UNSHARE repointed by its driver) is honoured
    without production ever doing a PATH lookup."""
    outer = "exec \"$NV3_UNSHARE\" --user --map-root-user --mount --propagation slave -- /bin/sh -c '" + CONTAIN_SETUP + "' nv3 \"$@\""
    return [UNSHARE, "--user", "--map-current-user", "--pid", "--fork", "--kill-child", "--mount-proc", "--", "/bin/sh", "-c", outer, "nv3"]


CONTAIN = contain_argv()  # the same prefix, frozen at import for readers
# What the container must look like from inside: pid 1 in a private /proc, the
# real ids, no capabilities at all, and the runtime dir's mask in place.
CONTAIN_PROBE = 'echo "$$ $(id -u) $(id -g) $(cat /proc/1/comm) CapEff=$(sed -n "s/^CapEff:[[:space:]]*//p" /proc/$$/status) runhide=$(ls -A /run/user/$(id -u) 2>/dev/null | wc -l)"'
# Where the per-card trust ledgers live (ledger_path()); the scenarios repoint it.
LEDGER_DIR = CARDS / "logs"
# The writable exceptions under $HOME (Work 3): the cargo registry and cargo's git
# dependency cache (measured: cargo build and cargo test need no other write under
# ~/.cargo — the .package-cache lock file is only read when nothing is downloaded),
# cargo-deny's advisory database (measured: `cargo deny check`, a gate step, takes
# an exclusive lock on ~/.cargo/advisory-dbs/db.lock even when nothing is fetched),
# and opencode's data dir (its session and log storage; measured with 2.2.5).
CARGO_REGISTRY = pathlib.Path.home() / ".cargo" / "registry"
CARGO_GIT = pathlib.Path.home() / ".cargo" / "git"
CARGO_DENY_DB = pathlib.Path.home() / ".cargo" / "advisory-dbs"
OPENCODE_DATA = pathlib.Path.home() / ".local" / "share" / "opencode"
PROTECTED = [
    "nucleus/v3/docs/",
    "nucleus/v3/cards/",
    "nucleus/v3/tools/",
    "nucleus/v3/scripts/",
    "nucleus/v3/verdicts/",
    "nucleus/v3/CORE_PATHS",
    "nucleus/v2/",
    "nucleus/src/",
]
GATE_CMD = "cd nucleus/v3 && bash scripts/gate.sh"
# Every git call here, and the opencode child, runs with replace refs, grafts and
# fsmonitor off (X-6-F1-F2): each rewrites what git reports, from files every
# worktree shares, so a committed tools/ edit can diff as nothing. The
# GIT_CONFIG_* entries are appended after any the caller set (git_env());
# advice.graftFileDeprecated=false silences the hint GIT_GRAFT_FILE makes git
# print on every call, which run() would fold into what it parses. Identical to
# scripts/git-env.sh, which explains each one.
# Two channels have one layer each (X-6-F1-F2-F2; git-env.sh gives the reasons):
# a caller's GIT_CONFIG_PARAMETERS (`git -c`) applies after GIT_CONFIG_COUNT,
# so an inherited -c core.fsmonitor=<hook> beats ours; it is refuse-only
# (git_state_problems names it) and is neither stripped nor unset. A
# GIT_REPLACE_REF_BASE outside refs/replace/ is neutralise-only:
# GIT_NO_REPLACE_OBJECTS disables replacement under any base, and the refusal
# does not list other bases.
# The commit-graph and the untracked cache are off too (X-6-F1-F2-F3): a
# hand-written graph's parents and Bloom filters, or a stale untracked cache,
# hide changes. A -c turning either back on beats this, so git_state_problems
# names it, and also names a graph that fails `git commit-graph verify`, a
# shallow repository and alternates (git-env.sh gives the reasons).
# core.trustctime=true and core.checkStat=default (X-6-F1-F2-F2-F1) put git's
# stat checks back: without ctime, or with only mtime and size, a same-size
# in-place edit with its mtime restored reads as unchanged. A -c beats them
# too, so git_state_problems names a false trustctime and any checkStat but
# default at every scope. core.ignoreCase=false: true, on a case-sensitive
# filesystem, drops an untracked case variant of a tracked file from every
# untracked listing; the refusal names a -c that beats it, not a file-scope
# true, which git sets itself on a case-insensitive filesystem.
GIT_ENV = {
    "GIT_NO_REPLACE_OBJECTS": "1",
    "GIT_GRAFT_FILE": "/dev/null",
    "GIT_CONFIG_COUNT": "7",
    "GIT_CONFIG_KEY_0": "core.fsmonitor",
    "GIT_CONFIG_VALUE_0": "false",
    "GIT_CONFIG_KEY_1": "advice.graftFileDeprecated",
    "GIT_CONFIG_VALUE_1": "false",
    "GIT_CONFIG_KEY_2": "core.commitGraph",
    "GIT_CONFIG_VALUE_2": "false",
    "GIT_CONFIG_KEY_3": "core.untrackedCache",
    "GIT_CONFIG_VALUE_3": "false",
    "GIT_CONFIG_KEY_4": "core.trustctime",
    "GIT_CONFIG_VALUE_4": "true",
    "GIT_CONFIG_KEY_5": "core.checkStat",
    "GIT_CONFIG_VALUE_5": "default",
    "GIT_CONFIG_KEY_6": "core.ignoreCase",
    "GIT_CONFIG_VALUE_6": "false",
}
GATE_PASS = "GATE EXIT=0"
OPENCODE_CONFIG = {
    "$schema": "https://opencode.ai/config.json",
    "permission": {
        "edit": "allow",
        "webfetch": "deny",
        "external_directory": {
            "*": "deny",
            str(pathlib.Path.home() / ".cargo" / "registry") + "/*": "allow",
            str(TARGET_DIR) + "/*": "allow",
        },
        # How opencode 2.0.32 applies this map, read from the installed binary
        # (~/.opencode/bin/opencode; [names] are its bundled JS functions):
        # - each key becomes a rule {action "shell", resource <key>}, in key order [yP, L$];
        # - the command line is parsed (tree-sitter-bash) and every `command` node,
        #   including those inside lists, pipes and $(...), is checked on its own text.
        #   cd/pushd/popd/chdir nodes are not checked. One denied command denies the
        #   whole call [wL, Nw, V];
        # - a pattern matches the whole command text: `*` is any run of characters
        #   (newlines too), `?` one character, and a trailing " *" is optional, so
        #   "rm *" also matches a bare "rm" [rb];
        # - the last matching rule wins [UC: findLast], so "*" must come first.
        # bash_permission() models this for the scenarios. Each denial is listed at the
        # command's start, after a space ("GIT_DIR=x git reset", "xargs rm") and after
        # a "/" ("/usr/bin/git reset"). Workers run git from their cwd, so any global
        # option before the verb (-C, -c, --git-dir, --work-tree) is denied outright, and
        # so are its environment forms (GIT_DIR=, GIT_WORK_TREE=, GIT_COMMON_DIR=, and
        # GIT_CONFIG*, which is -c and config redirection by another name). fetch, pull,
        # tag, reflog and fast-import write refs outside the card branch; a worker never
        # needs them, since the base is local and there is no network.
        # A guard-rail, not the enforcement: interpreters, `sh -c '...'`, eval, words
        # built from quotes or variables (g"it" reset, $G reset), combined short flags
        # (git branch -qf) and scripts that run git all pass it. So do:
        # - whitespace the patterns do not normalise: `git  reset` (two spaces), a tab
        #   between words, a backslash-newline continuation;
        # - `export GIT_DIR=...` followed by `git ...`: tree-sitter parses `export` as a
        #   declaration_command, not a command, so it is never checked;
        # - plumbing ref writers not denied by name (`git send-pack .`, `git http-push`);
        # - a non-fast-forward of another card branch (`git branch -f` through
        #   indirection). It is not attributable, since runners reset card branches
        #   with `worktree add -B`; merge-card.sh still refuses a card whose tip no
        #   longer carries its verdict, so it fails loudly, not silently.
        # The post-hoc scope check, which diffs against the tree as it was before the
        # run, catches the file edits. The post-hoc ref check (ref_violations) catches
        # every write of a ref that carries this run's commits or is protected,
        # whatever the spelling. The container's mask (rework R7) already refuses ref
        # writes outside refs/heads/card from inside; ref_violations still judges the
        # card/* branches the mask leaves writable and every write made outside one.
        "bash": {
            "*": "allow",
            **{
                pre + pat: "deny"
                for pat in (
                    "rm *", "sudo *", "curl *", "wget *", "brew *",
                    "git -*",
                    "git push*", "git reset*", "git checkout*", "git stash*",
                    "git fetch*", "git pull*", "git tag*", "git reflog*", "git fast-import*",
                    "GIT_DIR=*", "GIT_WORK_TREE=*", "GIT_COMMON_DIR=*", "GIT_CONFIG*",
                    "git rebase*", "git commit *--amend*", "git update-ref*", "git switch*", "git restore*",
                    "git replace*", "git update-index*", "git config*", "git filter-branch*",
                    "git worktree*", "git symbolic-ref*", "git notes*",
                    *(f"git branch{sep}{flag}*" for flag in ("-f", "-m", "-M", "-d", "-D", "-c", "-C") for sep in (" ", " * ")),
                    "git branch *--force*", "git branch *--move*", "git branch *--delete*", "git branch *--copy*",
                )
                for pre in ("", "* ", "*/")
            },
        },
    },
}


def git_env(base=None, override=True):
    """base (default os.environ) with GIT_ENV merged in. The caller's
    GIT_CONFIG_* entries are kept and GIT_ENV's appended after them, unless
    they are already the last ones (an environment that already has them).
    override=False leaves GIT_ENV's config entries out, for the one read that
    must see the configured value. A GIT_CONFIG_COUNT that is not a number is
    left alone: git then refuses every call, which fails closed."""
    env = dict(os.environ if base is None else base)
    env.update({k: v for k, v in GIT_ENV.items() if not k.startswith("GIT_CONFIG_")})
    n = env.get("GIT_CONFIG_COUNT") or "0"
    if not (n.isascii() and n.isdigit()):
        return env
    n = int(n)
    ours = [(GIT_ENV[f"GIT_CONFIG_KEY_{i}"], GIT_ENV[f"GIT_CONFIG_VALUE_{i}"]) for i in range(int(GIT_ENV["GIT_CONFIG_COUNT"]))]
    if n >= len(ours) and [(env.get(f"GIT_CONFIG_KEY_{n - len(ours) + i}"), env.get(f"GIT_CONFIG_VALUE_{n - len(ours) + i}")) for i in range(len(ours))] == ours:
        n -= len(ours)
    if override:
        for i, (key, val) in enumerate(ours):
            env[f"GIT_CONFIG_KEY_{n + i}"], env[f"GIT_CONFIG_VALUE_{n + i}"] = key, val
        n += len(ours)
    env["GIT_CONFIG_COUNT"] = str(n)
    return env


def run(cmd, cwd, env=None, timeout=None):
    p = subprocess.run(cmd, cwd=cwd, env=git_env(env), shell=isinstance(cmd, str), capture_output=True, text=True, timeout=timeout)
    return p.returncode, (p.stdout + p.stderr)


def free_gb(path):
    return shutil.disk_usage(path).free / 1e9


def parse_card(path):
    text = path.read_text()
    title = re.search(r"^# CARD ([^:]+):", text, re.M)
    card_id = title.group(1).strip() if title else path.stem.split(".")[0]

    def section(name):
        m = re.search(r"^## %s\n(.*?)(?=^## |\Z)" % re.escape(name), text, re.M | re.S)
        return m.group(1) if m else ""

    touch = [m.strip().strip("`") for m in re.findall(r"^- (.+)$", section("Touch only"), re.M)]
    accept = re.findall(r"^- `([^`]+)`", section("Acceptance"), re.M)
    # The per-card container opt-in (Work 5): a line `Container: podman` keeps the
    # runtime dir mounted for this card only, because the user manager's bus is the
    # one route a card may need (NBench's systemd-run forms). Anything else, or no
    # such line, leaves the mask on — fail closed. Only podman is honoured: the
    # owner's approval is podman-only (cards/ORCHESTRATOR.local.md rule 8).
    container = "podman" if re.search(r"^Container:[ \t]*podman[ \t]*$", text, re.M) else None
    return card_id, touch, accept, container


def validate_card(touch, accept):
    """The card-shape rules (PLAN-v3 §7.2). Returns an error string, or None."""
    if not touch:
        return "needs a Touch only list"
    for t in touch:
        # A note after the path makes the entry match nothing, so every edit
        # would be reported as outside Touch only.
        if re.search(r"[\s(]", t):
            return f"Touch only entry '{t}' is not a bare path or glob (put notes under Limits:)"
    if not accept:
        return "needs backticked Acceptance commands"
    if accept[-1].strip() != GATE_CMD:
        return f"the last Acceptance command must be exactly `{GATE_CMD}`"
    return None


def bash_permission(cmd, rules=None):
    """opencode's decision on a bash call, by the semantics recorded above
    OPENCODE_CONFIG's bash map (rules defaults to that map). Only the scenarios
    call it, so they test the real map. tree-sitter is approximated by a
    quote-aware cut at control operators, parentheses and command substitutions;
    the patterns also match after a space, so a part it leaves joined is still
    denied. Returns "allow", "deny", or "ask" if no rule matches a part."""
    rules = OPENCODE_CONFIG["permission"]["bash"] if rules is None else rules

    def glob(pat):
        rx = re.sub(r"[.+^${}()|[\]\\]", lambda m: "\\" + m.group(0), pat.replace("\\", "/"))
        rx = rx.replace("*", ".*").replace("?", ".")
        return rx[:-3] + "( .*)?" if rx.endswith(" .*") else rx

    parts, cur, q, i = [], "", None, 0
    while i < len(cmd):
        c, nxt = cmd[i], cmd[i + 1 : i + 2]
        redirect = (c in "&|" and cmd[i - 1 : i] in ("<", ">")) or c + nxt == "&>"  # 2>&1, >|, &>
        if q == "'":  # nothing is special inside '...'
            q = None if c == "'" else q
        elif c == "\\":  # an escaped character never cuts
            c, i = cmd[i : i + 2], i + 1
        elif c + nxt == "$(" or c == "`" or (q is None and c in ";|&()\n" and not redirect):
            parts.append(cur)
            cur, i = "", i + (2 if c == "$" else 1)
            continue
        elif c in "'\"":
            q = None if q == c else q or c
        cur, i = cur + c, i + 1
    parts.append(cur)
    cmds = [p.strip().replace("\\", "/") for p in parts]
    cmds = [p for p in cmds if p and p.split()[0] not in ("cd", "chdir", "popd", "pushd")]
    found = [next((e for p, e in reversed(list(rules.items())) if re.fullmatch(glob(p), c, re.S)), "ask") for c in cmds]
    return "deny" if "deny" in found else "ask" if "ask" in found else "allow"


def gate_passed(rc, out):
    """A gate run passes only with exit 0 AND a last line of exactly `GATE EXIT=0` (§7.6.4).

    The rule a reader of a gate run applies to fresh-gate.sh's output.
    promote-pass.sh reads only the last line (its gate call ends `|| true`),
    which is the same test while gate.sh exits with its own GATE EXIT value.
    main() no longer runs the gate (ENF-FASTGATE-1), so the suite's rows are
    what call this; they pin the rule."""
    lines = out.rstrip("\n").splitlines()
    return rc == 0 and bool(lines) and lines[-1].strip() == GATE_PASS


def failure_text(cmd, out):
    """The retry text for a failing Acceptance command: `$ cmd`, then every
    non-zero `STEP <name> EXIT=<n>` line of the whole output (column 0 only, so
    a nested script's indented echo is not listed), then the last 60 lines.

    gate.sh runs every step after a failing one, so in X-5c-F1 the later steps'
    output pushed `STEP fmt EXIT=1` out of the tail and three attempts never
    learned that rustfmt was what failed. With no failing STEP line the text is
    exactly the old `$ cmd` plus tail."""
    lines = out.splitlines()
    steps = [l.rstrip("\r") for l in lines if re.fullmatch(r"STEP \S+ EXIT=[1-9][0-9]*", l.rstrip("\r"))]
    head = f"$ {cmd}\n"
    if steps:
        head += "Failing steps (from the full output):\n" + "\n".join(steps) + "\n"
    return head + "\n".join(lines[-60:])


NO_TESTS_NOTE = "no tests ran: a cargo test acceptance command must run at least one test"


def cargo_stdout_taken(cmd):
    """True when every `cargo test` in an Acceptance command runs with its stdout
    taken by the line itself, so libtest's `test result:` summary cannot be in
    what the runner captures of the line (TOOL-LISTLINE-1). False when one runs
    with its stdout as the line's own, and when the scan does not close.

    Taken is: inside a command substitution, `$(...)` or backticks, unless a
    redirection inside it moves stdout again (`$(cargo test >&2)` prints on the
    line's stderr, which the runner captures too); or the command goes on to a
    pipe; or its last stdout redirection is a file (`>`, `>>`, `1>`). Not taken:
    `2>` and `2>&1` (stderr), `>&2` (stdout onto stderr), a duplication to any
    other descriptor, and a descriptor from 10 up (dash maps those to stdout).

    Why: a line that lists tests (`l=$(cargo test -- --list) && ... grep ...`),
    or runs one to check that it exists, takes cargo's output and prints nothing
    by design. The rule used to read that silence as zero tests, and failed
    C-2b, C-2c and C-2d on that line after all three attempts each (verdict C-2c).

    A quote-aware scan, as bash_permission's: single and double quotes,
    backslashes, and a stack of `$(...)`, backticks, bare parentheses and
    `${...}`, each with the command it interrupts suspended under it. Every
    occurrence of the text counts, quoted or not, as the rule's own
    `"cargo test" in cmd` does, and a `#` word ends the line (a comment). Each
    limit keeps the old rule, since the line then reads as direct: the text of
    a nested interpreter (`bash -c '...'`, eval) is not parsed; a redirection
    written outside the command (`done > f`, `{ ...; } > f`, `exec > f`) is not
    seen; a `case` pattern's `)` can close a `$(...)` early; `&>` is not POSIX
    (dash backgrounds the command, its stdout on the line) and ends the
    command; `|&` (bash only; dash refuses the line) reads as a pipe."""
    LINE, CAP, FILE, PIPE, OTHER = "line", "cap", "file", "pipe", "other"  # where a stream goes
    open_ = []  # [kind, the quote open outside it, its closer, the command it interrupts]
    taken = []
    quote, word, i = None, 0, 0

    def command():
        # A new simple command. Inside a substitution its stdout is the substitution's.
        return {"d": len(open_), "has": False, "so": CAP if any(f[0] == "S" for f in open_) else LINE, "se": LINE, "moved": False}

    def end(cur):
        # A simple command is over: its cargo test, if any, is judged by where its stdout went.
        if cur["has"]:
            taken.append(cur["so"] in (CAP, FILE, PIPE))

    cur = command()
    n = len(cmd)
    while i < n:
        c = cmd[i]
        if cmd.startswith("cargo test", i):
            cur["has"] = True
            i = word = i + len("cargo test")
            continue
        if quote == "'":
            if c == "'":
                quote = None
            i += 1
            continue
        if c == "\\":
            i += 2
            continue
        if c == "'" and quote != '"':
            quote = "'"
            i += 1
            continue
        if c == '"':
            quote = None if quote == '"' else '"'
            i += 1
            continue
        top = open_[-1] if open_ else None
        if top is not None and top[2] == c and c in ")`":
            # The bracket's last command ends; the one it interrupted resumes.
            end(cur)
            open_.pop()
            quote, cur = top[1], top[3]
            i = word = i + 1
            continue
        if c == "`" or cmd.startswith("$(", i):
            open_.append(["S", quote, "`" if c == "`" else ")", cur])
            quote, cur = None, command()
            i = word = i + (2 if c == "$" else 1)
            continue
        if quote == '"':
            i += 1
            continue
        if cmd.startswith("${", i):
            open_.append(["B", None, "}", None])
            i += 2
            continue
        if c == "(" and (top is None or top[0] != "B"):
            open_.append(["P", None, ")", cur])
            cur = command()
            i = word = i + 1
            continue
        if c == "}" and top is not None and top[0] == "B":
            open_.pop()
            i += 1
            continue
        if len(open_) == cur["d"]:
            if c == "|":
                if cmd[i + 1 : i + 2] != "|" and not cur["moved"]:
                    cur["so"] = PIPE  # the pipe is set up first; a stdout redirection undoes it
                end(cur)
                cur = command()
                i = word = i + 1
                continue
            if c in "&;\n":
                end(cur)
                cur = command()
                i = word = i + 1
                continue
            if c == "#" and i == word:
                break
            if c in "<>":
                fd, op = cmd[word:i], c
                num = fd or ("0" if op == "<" else "1")  # no number: stdin for <, stdout for >
                i += 1
                if cmd[i : i + 1] == "&":  # <& or >&: a duplication, or a closing (&-)
                    i += 1
                    tgt = ""
                    while i < n and cmd[i] not in " \t\n;&|<>()":
                        tgt += cmd[i]
                        i += 1
                    if num == "1":
                        cur["so"], cur["moved"] = (cur["se"] if tgt == "2" else cur["so"] if tgt == "1" else OTHER), True
                    elif num == "2":
                        cur["se"] = cur["so"] if tgt == "1" else cur["se"] if tgt == "2" else OTHER
                else:
                    if cmd[i : i + 1] in "<>|":  # >> or >|
                        i += 1
                    if num == "1" and op == ">":
                        cur["so"], cur["moved"] = FILE, True
                    elif num == "2" and op == ">":
                        cur["se"] = FILE
                word = i
                continue
        if c in " \t":
            i += 1
            word = i
            continue
        i += 1
    end(cur)
    if open_ or quote or not taken:
        return False
    return all(taken)


def no_tests_ran(cmd, rc, out):
    """The no-tests-ran rule on one Acceptance command: NO_TESTS_NOTE when the
    line passed (rc 0), says `cargo test`, and no test passed in what the runner
    captured of it; None when the line stands.

    The rule's evidence is libtest's own summary, `test result: ok. N passed`,
    and cargo prints one per test binary it runs. A filter that matches nothing
    exits 0 with `0 passed; ...; N filtered out` for every binary, which let a
    no-op attempt pass acceptance before f3dec510 (v2) and S-0 (v3) added the
    rule. So:

    - a summary in the output decides, exactly as before: none with a test
      passed is the note (the filter case; a binary with no tests beside
      passing ones does not count, the sum does);
    - no summary at all: the note too, unless the line takes cargo's stdout
      itself (cargo_stdout_taken). A direct `cargo test` that prints no summary
      ran no binary (`--no-run`, a target with nothing to run), so it fails
      closed as before; a line that captures, pipes or redirects the output
      hides the summary by construction, and its own checks are the line's
      (TOOL-LISTLINE-1, verdict C-2c).

    A line that shows the summary again (a pass-through pipe, a re-printed
    variable) is judged on it like any other: evidence outranks the exemption."""
    if rc or "cargo test" not in cmd:
        return None
    if "test result: " not in out and cargo_stdout_taken(cmd):
        return None
    return None if sum(int(n) for n in re.findall(r"test result: ok\. (\d+) passed", out)) else NO_TESTS_NOTE


def in_scope(path, touch):
    return any(fnmatch.fnmatch(path, pat) or path.startswith(pat.rstrip("*")) for pat in touch)


def git_paths(args, wt):
    """NUL-separated git path output. Without -z git C-quotes non-ASCII paths
    ("nucleus/v3/docs/\\303\\251.md"), which then match no PROTECTED prefix.
    A failed git raises CalledProcessError: an empty listing would read as
    "nothing changed" and pass every scope rule."""
    cmd = [GIT, args[0], "-z", *args[1:]]
    p = subprocess.run(cmd, cwd=wt, env=git_env(), capture_output=True, text=True, encoding="utf-8", errors="surrogateescape")
    if p.returncode != 0:
        raise subprocess.CalledProcessError(p.returncode, cmd, p.stdout, p.stderr)
    return [f for f in p.stdout.split("\0") if f]


def gitlink_problems(wt):
    """One line per mode 160000 (gitlink) entry in wt's index. A committed
    gitlink makes the runner's own status and diff recurse into a nested .git
    that a worker wrote inside the worktree — the worktree is a writable
    exception, so rework R2's allow-list cannot cover it — and that gitdir's
    config and attributes can run a filter outside every container (measured on
    a scratch repo, verdict X-6-F1-F1-F2-F1-F2 R3). So every check that is about
    to status or diff wt refuses the gitlink first; ls-files --stage reads only
    the index, so it runs no filter. A failed listing is one line, never []."""
    try:
        ents = git_paths(["ls-files", "--stage", "-z", "--full-name", "--", ":/"], wt)
    except subprocess.CalledProcessError as e:
        return [f"git ls-files --stage failed (exit {e.returncode}): {((e.stderr or '').strip().splitlines() or ['no stderr'])[0]} (cannot check for gitlinks)"]
    out = []
    for e in ents:
        if e[:6] == "160000":
            out.append(f'{e.split(chr(9), 1)[1]} is a gitlink in the index (mode 160000; the nested .git a worker writes under it can run worktree code outside the container)')
    return out


def worktree_changes(wt):
    """Every uncommitted change in wt as (XY, path) status entries, untracked
    files included whatever hides them (X-6-F1-F2-F2-F1). --untracked-files=all
    beats status.showUntrackedFiles=no. Excludes (core.excludesFile from any
    scope, the XDG default ignore file, info/exclude, an untracked .gitignore
    ignoring itself) hide untracked files under any flag, so --ignored=matching
    lists the ignored ones too ("!!", a whole directory when a pattern matches
    it), and one is dropped only when `git check-ignore -v` names, as its rule,
    a .gitignore tracked in the index at or above it. That is sound: a new or
    edited .gitignore is itself a listed change, and it hides only paths below
    its own directory; "at or above" keeps a core.excludesFile naming a tracked
    .gitignore from hiding paths elsewhere. Tracked .gitignores are matched as
    exact names, never as pathspecs. A failed status, ls-files or check-ignore
    raises CalledProcessError, as git_paths does: never a partial set. A gitlink
    in the index raises before the status runs (gitlink_problems, rework R3):
    the status would recurse into the gitlink's nested .git and could run its
    filter outside the container."""
    gl = gitlink_problems(wt)
    if gl:
        raise subprocess.CalledProcessError(1, [GIT, "ls-files", "--stage"], "", "\n".join(gl))
    ents = git_paths(["status", "--porcelain", "--no-renames", "--ignore-submodules=none", "--untracked-files=all", "--ignored=matching"], wt)
    # Porcelain -z entries are "XY <path>"; --no-renames means no "orig path" entries.
    out = [(e[:2], e[3:]) for e in ents if e[:2] != "!!"]
    ignored = [e[3:] for e in ents if e[:2] == "!!"]
    if not ignored:
        return out
    tracked = set(git_paths(["ls-files", "--full-name", "--", ":(top,glob)**/.gitignore"], wt))
    cmd = [GIT, "check-ignore", "-v", "-z", "--stdin"]
    p = subprocess.run(cmd, cwd=wt, env=git_env(), input="".join(f + "\0" for f in ignored), capture_output=True, text=True, encoding="utf-8", errors="surrogateescape")
    if p.returncode not in (0, 1):  # 1: no path matched, so none is dropped
        raise subprocess.CalledProcessError(p.returncode, cmd, p.stdout, p.stderr)
    rec = p.stdout.split("\0")
    hidden_by_tracked = set()
    for src, path in zip(rec[0::4], rec[3::4]):
        # The directory the rule hides in: "" for the top, else "<dir>/".
        if src in tracked and path.startswith(src[: -len(".gitignore")]):
            hidden_by_tracked.add(path)
    return out + [("!!", f) for f in ignored if f not in hidden_by_tracked]


class ObjectsUnverified(subprocess.CalledProcessError):
    """changed_files' refusal when verify_objects reports problems (the lines
    are in .problems; .files is the listing as git gave it, which the lie may
    have shortened). A CalledProcessError, so every caller that refuses a
    failed listing refuses this too."""

    def __init__(self, problems, cmd, files):
        super().__init__(1, cmd, "", "\n".join(problems))
        self.problems = problems
        self.files = files


def _verify_ids(wt, name, want, d):
    """Hash-verify the ids in want, as _verify_ids in scripts/git-env.sh does
    (it says why): problem lines, [] when every id comes back. d is an empty
    temp dir outside the repository."""
    if not want:
        return [f"{name}: the object listing is empty (cannot verify objects)"]
    env = git_env()
    # index-pack and show-index run outside any repository (the ceiling stops
    # the search at d), so index-pack's collision check reads no repository object.
    out = {k: v for k, v in env.items() if k not in ("GIT_DIR", "GIT_WORK_TREE", "GIT_COMMON_DIR", "GIT_OBJECT_DIRECTORY")}
    out["GIT_CEILING_DIRECTORIES"] = str(d.parent)

    def failed(step, p):
        return [f"{name}: git {step} failed (exit {p.returncode}; cannot verify objects)"]

    p = subprocess.run([GIT, "rev-parse", "--show-object-format"], cwd=wt, env=env, capture_output=True, text=True)
    if p.returncode:
        return failed("rev-parse", p)
    fmt = p.stdout.strip()
    with open(d / "p.pack", "wb") as fh:
        cmd = [GIT, "pack-objects", "--stdout", "-q", "--no-reuse-object", "--window=0", "--compression=0"]
        p = subprocess.run(cmd, cwd=wt, env=env, input="".join(i + "\n" for i in want).encode(), stdout=fh, stderr=subprocess.PIPE)
    if p.returncode:
        return failed("pack-objects", p)
    p = subprocess.run([GIT, "index-pack", f"--object-format={fmt}", "-o", "p.idx", "p.pack"], cwd=d, env=out, capture_output=True)
    if p.returncode:
        return failed("index-pack", p)
    with open(d / "p.idx", "rb") as fh:
        p = subprocess.run([GIT, "show-index", f"--object-format={fmt}"], cwd=d, env=out, stdin=fh, capture_output=True, text=True)
    if p.returncode:
        return failed("show-index", p)
    # show-index prints "<offset> <id> (<crc>)".
    got = {f[1] for f in (l.split(" ") for l in p.stdout.splitlines()) if len(f) > 1}
    return [f"object {o} fails its hash (git state hides changes)" for o in sorted(set(want) - got)]


def verify_objects(wt, base, tip):
    """The problem lines of a hash check of every commit and tree a base...tip
    consumer reads ([] when there are none): the twin of verify_objects in
    scripts/git-env.sh, which gives the class, the object set and why
    (X-6-F1-F2-F3-F1), and prints the same lines. A failed git step is a
    problem line, never "nothing found". Caches nothing."""
    env = git_env()

    def failed(step, p):
        return [f"verify_objects: git {step} failed (exit {p.returncode}; cannot verify objects)"]

    try:
        d = pathlib.Path(tempfile.mkdtemp())
    except OSError:
        return ["verify_objects: cannot create a temporary directory (cannot verify objects)"]
    try:
        p = subprocess.run([GIT, "rev-list", "--boundary", f"{base}...{tip}", "--"], cwd=wt, env=env, capture_output=True, text=True)
        if p.returncode:
            return failed("rev-list", p)
        commits = [c.lstrip("-") for c in p.stdout.split()]
        # Exit 1 is no merge base (unrelated histories); anything else fails.
        p = subprocess.run([GIT, "merge-base", "--all", base, tip], cwd=wt, env=env, capture_output=True, text=True)
        if p.returncode > 1:
            return failed("merge-base", p)
        mbs = p.stdout.split()
        p = subprocess.run([GIT, "rev-list", "--objects", "--no-object-names", "--filter=blob:none", "--no-walk", base, tip, *mbs, "--"], cwd=wt, env=env, capture_output=True, text=True)
        if p.returncode:
            return failed("rev-list", p)
        roots = p.stdout.split()
        if not roots:
            return ["verify_objects: the object listing is empty (cannot verify objects)"]
        return _verify_ids(wt, "verify_objects", commits + mbs + roots, d)
    finally:
        shutil.rmtree(d, ignore_errors=True)


def changed_files(wt, base):
    # Raises (from git_paths or worktree_changes) if a listing fails; never a
    # partial set. --no-renames: a rename must report its source path, or a
    # protected file could be moved out of a protected directory unnoticed.
    # The other two flags beat config at any scope, GIT_CONFIG_PARAMETERS
    # included (X-6-F1-F2-F2-F1): --no-relative, since diff.relative makes a
    # diff run below the top print cwd-relative paths and drop the rest;
    # --ignore-submodules=none, since diff.ignoreSubmodules=all, or
    # submodule.<name>.ignore=all in a worktree .gitmodules (tracked or not),
    # drops an added gitlink. changed_since passes the same three.
    files = set(git_paths(["diff", "--no-renames", "--no-relative", "--ignore-submodules=none", "--name-only", f"{base}...HEAD"], wt))
    # A forged object makes the diff list nothing (verify_objects), so the
    # listing is trusted only once the objects verify. The diff runs first only
    # so that a git failure (a bad base) is still named as the diff's.
    probs = verify_objects(wt, base, "HEAD")
    files.update(f for _, f in worktree_changes(wt))
    out = sorted(f for f in files if f and f not in ("opencode.json",) and not f.endswith("Cargo.lock"))
    if probs:
        raise ObjectsUnverified(probs, ["verify_objects", str(base), "HEAD"], out)
    return out


def changed_since(wt, rev, f):
    """True unless f in the worktree is exactly as in rev's tree (committed,
    staged, unstaged or untracked). Diffs rev itself, not a merge-base, so an
    amend or rebase that drops rev's commits cannot hide the change; any git
    error counts as changed. A gitlink in the index counts as changed too
    (gitlink_problems, rework R3): the diff could recurse into the gitlink's
    nested .git, so it must not run."""
    if gitlink_problems(wt):
        return True
    rc, diff = run([GIT, "diff", "--no-renames", "--no-relative", "--ignore-submodules=none", "--name-only", rev, "--", f], wt)
    rc2, untracked = run([GIT, "ls-files", "--others", "--", f], wt)
    return bool(rc or rc2 or diff.strip() or untracked.strip())


def ledger_path(card_id):
    return LEDGER_DIR / f"{card_id}.ledger.jsonl"


def ledger_append(path, rec):
    """One JSON line, on disk before the caller goes on: the start record must
    exist before the worker can commit, the end record before the runner exits."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a") as fh:
        fh.write(json.dumps(rec) + "\n")
        fh.flush()
        os.fsync(fh.fileno())


def ledger_move_aside(path, card_id):
    """Rename the ledger at path to <card_id>.ledger.<stamp>[-<n>].jsonl beside
    it, never over an earlier one, and return the new path. The old ranges are
    kept for the record; nothing reads them again."""
    stamp = time.strftime("%Y%m%d-%H%M%S")
    aside = path.with_name(f"{card_id}.ledger.{stamp}.jsonl")
    n = 1
    while aside.exists():
        n += 1
        aside = path.with_name(f"{card_id}.ledger.{stamp}-{n}.jsonl")
    path.rename(aside)
    return aside


# A full commit id as the runner writes it (git rev-parse HEAD): the only shape
# worker_commits() accepts from the ledger, and the only one main() records as an end.
OID_RE = re.compile(r"[0-9a-f]{40}")


def worker_commits(wt, base, path):
    """The commits made while a worker ran, read from the trust ledger at path,
    or None when they cannot be listed (a malformed record, a failed git), which
    callers treat as "trust nothing".

    Each run appends a start record (HEAD before its first attempt) and, on every
    exit from main(), an end record (HEAD once the child is dead). A closed
    range's worker commits are rev-list base..end minus base..start, which also
    covers commits that do not descend from start (an amend, a rebase or reset,
    then new commits). A range with no end (the runner was SIGKILLed, the power
    went) fails closed: every commit in base..HEAD outside base..start counts.
    That includes the current run, whose range is open until it exits. Commits
    made between runs, where the gate's verdict commit lands, are in no range.
    Ranges are keyed on commit ids, so a rebase or amend between runs would
    also put an earlier run's commits, a forged verdict among them, in no range
    under new ids: main() refuses a --keep run when a closed range's end is no
    longer an ancestor of HEAD (ledger_rewritten), and --trust-existing, after
    the operator inspected the branch, moves that ledger aside and starts a new
    one at HEAD.

    Only well-formed records are read: every line a JSON object with a string
    run, every start a full lowercase 40-hex id (OID_RE), every end one or null.
    Anything else means "trust nothing", never a repair or a skip: an
    unparsable line, a number, a ref name, or an option-shaped id such as
    "--all", which git would read as an option that empties the worker set and
    so exempts a forged verdict. A well-formed id git does not know fails the
    rev-list, which is "trust nothing" too.

    The ledger is outside the worktree, in cards/logs/, which the worker's file
    tools cannot reach (external_directory: deny); its bash still can. So this
    closes the accidental and rationalized paths (a worker "fixing" a scope
    report, a --keep rerun of a branch an earlier run forged on), not a
    determined adversary with a shell."""
    try:
        recs = [json.loads(l) for l in path.read_text().splitlines() if l.strip()]
    except (OSError, ValueError, RecursionError):
        return None
    oid = lambda v: isinstance(v, str) and OID_RE.fullmatch(v) is not None
    starts, ends = {}, {}
    for r in recs:
        if not isinstance(r, dict) or not isinstance(r.get("run"), str):
            return None
        if "start" in r:
            if not oid(r["start"]):
                return None
            starts.setdefault(r["run"], r["start"])  # the earliest start is the widest range
        elif "end" in r:
            if r["end"] is not None and not oid(r["end"]):
                return None
            ends[r["run"]] = r["end"]
    worker = set()
    for run_id, start in starts.items():
        # END ^START ^BASE is base..END minus base..START. --end-of-options stops
        # git reading any later word as an option (base is operator input, from
        # --base), and the exclusions are spelled ^REV rather than --not because,
        # after --end-of-options, --not would itself be read as a revision.
        p = subprocess.run([GIT, "rev-list", "--end-of-options", ends.get(run_id) or "HEAD", f"^{start}", f"^{base}", "--"], cwd=wt, env=git_env(), capture_output=True, text=True)
        if p.returncode != 0:
            return None
        worker.update(p.stdout.split())
    return worker


def ledger_rewritten(wt, path):
    """The ends of the ledger's closed ranges that are no longer ancestors of
    HEAD in wt, each listed once: the branch was rewritten (rebased, amended,
    reset) since those runs. If end is still an ancestor, every commit up to
    it is byte-identical (each id hashes its parents'), so the range still
    names the commits it named; an amended tip moves end but leaves start in
    place, which is why end is the one checked. Open ranges (end null or
    absent) are not listed: worker_commits already fails them closed.

    The records are read with worker_commits' validation, repeated here
    because that function is left as it is: every line a JSON object with a
    string run, every start a full 40-hex id (OID_RE), every end one or null.
    A ledger that does not validate returns [] ("not judged here"):
    worker_commits returns None for it and the run already trusts nothing, so
    it is not refused twice. An end git cannot judge (merge-base exits other
    than 0 or 1, e.g. the object is gone) is listed as
    "<end> (git merge-base failed, exit N)": fail closed."""
    try:
        recs = [json.loads(l) for l in path.read_text().splitlines() if l.strip()]
    except (OSError, ValueError, RecursionError):
        return []
    oid = lambda v: isinstance(v, str) and OID_RE.fullmatch(v) is not None
    starts, ends = set(), {}
    for r in recs:
        if not isinstance(r, dict) or not isinstance(r.get("run"), str):
            return []
        if "start" in r:
            if not oid(r["start"]):
                return []
            starts.add(r["run"])
        elif "end" in r:
            if r["end"] is not None and not oid(r["end"]):
                return []
            ends[r["run"]] = r["end"]  # the last end wins, as in worker_commits
    gone = []
    for end in dict.fromkeys(e for run_id, e in ends.items() if run_id in starts and e):
        p = subprocess.run([GIT, "merge-base", "--is-ancestor", end, "HEAD"], cwd=wt, env=git_env(), capture_output=True, text=True)
        if p.returncode == 1:
            gone.append(end)
        elif p.returncode != 0:
            gone.append(f"{end} (git merge-base failed, exit {p.returncode})")
    return gone


def _verify_history(wt, base, tip):
    """The problem lines of a hash check of every commit and tree that a
    path-limited `git log base..tip -- <path>` reads ([] when there are none):
    verify_objects' set, plus the commits of base..tip with their boundary (the
    parents the oldest range commits are compared against), plus every tree
    under each of those commits. A path-limited log compares each commit's
    tree with its parent's, so an interior tree that is never hashed can make
    a worker's commit look TREESAME and hide it (X-6-F1-F2-F3-F1 Finding 1).
    A failed git step is a problem line, never "nothing found". Caches
    nothing. Blobs are not read by such a log, so they are not verified."""
    env = git_env()

    def failed(step, p):
        return [f"verify_objects: git {step} failed (exit {p.returncode}; cannot verify objects)"]

    try:
        d = pathlib.Path(tempfile.mkdtemp())
    except OSError:
        return ["verify_objects: cannot create a temporary directory (cannot verify objects)"]
    try:
        # verify_objects' three listings, repeated (its set is the floor).
        p = subprocess.run([GIT, "rev-list", "--boundary", f"{base}...{tip}", "--"], cwd=wt, env=env, capture_output=True, text=True)
        if p.returncode:
            return failed("rev-list", p)
        commits = [c.lstrip("-") for c in p.stdout.split()]
        # Exit 1 is no merge base (unrelated histories); anything else fails.
        p = subprocess.run([GIT, "merge-base", "--all", base, tip], cwd=wt, env=env, capture_output=True, text=True)
        if p.returncode > 1:
            return failed("merge-base", p)
        mbs = p.stdout.split()
        p = subprocess.run([GIT, "rev-list", "--objects", "--no-object-names", "--filter=blob:none", "--no-walk", base, tip, *mbs, "--"], cwd=wt, env=env, capture_output=True, text=True)
        if p.returncode:
            return failed("rev-list", p)
        roots = p.stdout.split()
        # The log's own range, boundary included, marker stripped.
        p = subprocess.run([GIT, "rev-list", "--boundary", f"{base}..{tip}", "--"], cwd=wt, env=env, capture_output=True, text=True)
        if p.returncode:
            return failed("rev-list", p)
        hist = list(dict.fromkeys(c.lstrip("-") for c in p.stdout.split()))
        # Every tree under each listed commit. --no-walk over the commits, not
        # `rev-list --objects base..tip`: with a negative revision, --objects
        # leaves out every tree reachable from the excluded side, so a subtree
        # shared with an edge commit would never be listed though the log reads
        # it. The walk lists a tree shared between commits once, so the cost is
        # the distinct trees of the range, not commits x trees. --stdin: a long
        # range stays off argv.
        trees = []
        if hist:
            cmd = [GIT, "rev-list", "--objects", "--no-object-names", "--filter=blob:none", "--no-walk", "--stdin"]
            p = subprocess.run(cmd, cwd=wt, env=env, input="".join(c + "\n" for c in hist), capture_output=True, text=True)
            if p.returncode:
                return failed("rev-list", p)
            trees = p.stdout.split()
        if not roots:
            return ["verify_objects: the object listing is empty (cannot verify objects)"]
        return _verify_ids(wt, "verify_objects", list(dict.fromkeys(commits + mbs + roots + hist + trees)), d)
    finally:
        shutil.rmtree(d, ignore_errors=True)


def gate_committed(wt, base, f, card_id, pre_head, ledger=None):
    """True if the last commit before this run (pre_head) to touch f is the
    gate's verdict commit for this card. A subject alone proves nothing (a
    worker can write one), so the commit must also be no worker commit in the
    trust ledger, and the caller requires f untouched since pre_head. ledger
    None checks the subject only: the unit scenarios, which have no runs.
    main() always passes one. Objects that fail _verify_history(base, pre_head),
    which covers every commit and tree the path-limited log reads, are False
    before anything is read, ledger or not: a forged commit can carry any
    subject, and the log compares every interior commit's tree with its
    parent's, so one forged tree there can hide a worker's change to f
    (X-6-F1-F2-F3-F1 Finding 1)."""
    if _verify_history(wt, base, pre_head):
        return False
    _, out = run([GIT, "log", "-1", "--format=%H %s", f"{base}..{pre_head}", "--", f], wt)
    sha, _, subject = out.strip().partition(" ")
    if not subject.startswith(f"nucleus v3: {card_id} verdict "):
        return False
    if ledger is None:
        return True
    worker = worker_commits(wt, base, ledger)
    return worker is not None and sha not in worker


def git_state_problems(wt, index=True):
    """One line per piece of git state in wt that hides changes, as
    git_state_refuse in scripts/git-env.sh reports them: replace refs, a graft
    file (common dir or this worktree's git dir), a shallow repository, an
    alternates file or GIT_ALTERNATE_OBJECT_DIRECTORIES, a core.fsmonitor that
    is set and not false at any scope (read without GIT_ENV's override, which
    would make it always read false), a core.commitGraph or
    core.untrackedCache that is not false under GIT_ENV (only a caller's
    GIT_CONFIG_PARAMETERS can beat it), GIT_TEST_COMMIT_GRAPH (forces graph
    reads), a commit-graph that `git commit-graph verify` (run without the
    override) rejects, a false core.trustctime or a core.checkStat other than
    default at any scope (read without the override; GIT_ENV puts git's
    defaults back over the config files, and only a caller's
    GIT_CONFIG_PARAMETERS beats that), a core.ignoreCase that is not false
    under GIT_ENV, and, with index, entries marked assume-unchanged
    (lowercase ls-files -v tag) or skip-worktree (S), which status and diff
    skip, and a clean filter on a tracked path (a filter attribute whose
    driver has filter.<driver>.clean or .process set at any scope). GIT_ENV
    neutralises replace refs, grafts, fsmonitor, the two caches, the two stat
    keys and core.ignoreCase; nothing neutralises shallow entries, alternates,
    the index flags or a clean filter. Nor an fsmonitor hook from a caller's
    GIT_CONFIG_PARAMETERS (`git -c`), which applies after GIT_ENV's
    GIT_CONFIG_COUNT entries: the override=False read keeps the variable and
    names the hook ("command line:"), so this refusal is its only layer.
    Replace refs under another GIT_REPLACE_REF_BASE are not listed:
    GIT_NO_REPLACE_OBJECTS disables them whatever the base, so GIT_ENV is
    their only layer. A git failure is one line, never [].
    Nothing is cleared: the operator decides."""
    def git(*args, override=True, ok=(0,)):
        cmd = [GIT, *args]
        p = subprocess.run(cmd, cwd=wt, env=git_env(override=override), capture_output=True, text=True, encoding="utf-8", errors="surrogateescape")
        if p.returncode not in ok:
            raise subprocess.CalledProcessError(p.returncode, cmd, p.stdout, p.stderr)
        return p

    probs = []
    try:
        probs += [f"replace ref {ref}" for ref in git("for-each-ref", "--format=%(refname)", "refs/replace/").stdout.splitlines() if ref]
        dirs = dict.fromkeys(git("rev-parse", "--path-format=absolute", "--git-common-dir", "--git-dir").stdout.splitlines())
        probs += [f"graft file {d}/info/grafts" for d in dirs if d and os.path.lexists(f"{d}/info/grafts")]
        cmd = ("rev-parse", "--path-format=absolute", "--is-shallow-repository", "--git-path", "shallow", "--git-path", "objects/info/alternates")
        shallow, spath, apath = (git(*cmd).stdout.splitlines() + ["", "", ""])[:3]
        if not apath:
            raise subprocess.CalledProcessError(0, [GIT, *cmd], "", "no alternates path in its output")
        if shallow == "true":
            probs.append(f"shallow repository ({os.environ.get('GIT_SHALLOW_FILE') or spath})")
        if os.path.lexists(apath):
            probs.append(f"alternates file {apath}")
        if os.environ.get("GIT_ALTERNATE_OBJECT_DIRECTORIES"):
            probs.append(f"GIT_ALTERNATE_OBJECT_DIRECTORIES is '{os.environ['GIT_ALTERNATE_OBJECT_DIRECTORIES']}' in the environment")
        p = git("config", "-z", "--show-origin", "--get-all", "core.fsmonitor", override=False, ok=(0, 1))
        rec = p.stdout.split("\0") if p.returncode == 0 else []
        for origin, val in zip(rec[0::2], rec[1::2]):
            if val.lower() not in ("false", "no", "off", "0"):
                probs.append(f"core.fsmonitor is '{val}' ({origin})")
        # Every entry at every scope, read as git_state_refuse does (git-env.sh
        # says why): --type=bool parses trustctime as git does.
        p = git("config", "-z", "--show-origin", "--type=bool", "--get-all", "core.trustctime", override=False, ok=(0, 1))
        rec = p.stdout.split("\0") if p.returncode == 0 else []
        probs += [f"core.trustctime is '{val}' ({origin})" for origin, val in zip(rec[0::2], rec[1::2]) if val == "false"]
        p = git("config", "-z", "--show-origin", "--get-all", "core.checkStat", override=False, ok=(0, 1))
        rec = p.stdout.split("\0") if p.returncode == 0 else []
        probs += [f"core.checkStat is '{val}' ({origin})" for origin, val in zip(rec[0::2], rec[1::2]) if val.lower() != "default"]
        for key in ("core.commitGraph", "core.untrackedCache", "core.ignoreCase"):
            p = git("config", "-z", "--show-origin", "--get", key, ok=(0, 1))
            origin, val = (p.stdout.split("\0") + ["", ""])[:2]
            if p.returncode == 1:
                probs.append(f"{key} is not set under the environment (its false is missing)")
            elif val.lower() not in ("false", "no", "off", "0"):
                probs.append(f"{key} is '{val}' ({origin}), over the environment's false")
        val = os.environ.get("GIT_TEST_COMMIT_GRAPH", "")
        if val.lower() not in ("", "false", "no", "off", "0"):
            probs.append(f"GIT_TEST_COMMIT_GRAPH is '{val}' in the environment (forces commit-graph reads)")
        # Without the override (git-env.sh says why); -c keeps the grafts hint out.
        p = git("-c", "advice.graftFileDeprecated=false", "commit-graph", "verify", override=False, ok=(0, 1))
        if p.returncode == 1:
            first = ((p.stdout + p.stderr).splitlines() or [""])[0]
            probs.append(f"commit-graph fails verification ({first or 'no output'})")
        if index:
            for e in git("ls-files", "-v", "-z", "--full-name", "--", ":/").stdout.split("\0"):
                tag, path = e[:1], e[2:]
                if tag.islower():
                    probs.append(f"{path} is marked assume-unchanged in the index (ls-files -v tag {tag})")
                if tag in ("S", "s"):
                    probs.append(f"{path} is marked skip-worktree in the index (ls-files -v tag {tag})")
            # Clean filters, refuse-only (git-env.sh says why): attributes as
            # status reads them, from the top, since check-attr takes paths
            # relative to its cwd.
            top = git("rev-parse", "--show-toplevel").stdout.rstrip("\n")
            paths = git("ls-files", "-z", "--full-name", "--", ":/").stdout
            cmd = [GIT, "check-attr", "-z", "--stdin", "filter"]
            p = subprocess.run(cmd, cwd=top, env=git_env(), input=paths, capture_output=True, text=True, encoding="utf-8", errors="surrogateescape")
            if p.returncode != 0:
                raise subprocess.CalledProcessError(p.returncode, cmd, p.stdout, p.stderr)
            # No value is skipped, the state words included: git runs
            # filter.set.clean for `filter=set` (git-env.sh says why).
            rec, drivers = p.stdout.split("\0"), {}
            for path, val in zip(rec[0::3], rec[2::3]):
                drivers.setdefault(val, []).append(path)
            for d, used in drivers.items():
                for kind in ("clean", "process"):
                    q = git("config", "-z", "--show-origin", "--get-all", f"filter.{d}.{kind}", override=False, ok=(0, 1))
                    cfg = q.stdout.split("\0") if q.returncode == 0 else []
                    probs += [f"filter={d} is on {len(used)} tracked path(s) (first: {used[0]}), and filter.{d}.{kind} is '{val}' ({origin})" for origin, val in zip(cfg[0::2], cfg[1::2])]
    except subprocess.CalledProcessError as e:
        why = ((e.stderr or "").strip().splitlines() or ["no stderr"])[0]
        probs.append(f"{' '.join(e.cmd)} failed (exit {e.returncode}): {why} (cannot check git state)")
    return probs


def scope_violations(wt, base, touch, card_id=None, pre_head=None, ledger=None):
    """Changed files outside the card's Touch only, or in a protected path.
    The gate commits verdicts/<ID>.md on the card branch between rounds, so a
    base...HEAD diff shows it, and X-6's round-2 worker reverted it to clear
    this check. That one file is exempt while it is exactly as the gate left
    it at pre_head (HEAD before this run's first attempt) and the ledger shows
    no worker made the commit that wrote it (gate_committed).
    Git state that hides changes is a violation too (git_state_problems), so
    every scope check names it; the checks below still run under GIT_ENV.
    A gitlink in the index is refused before the first status or diff below
    (gitlink_problems, rework R3): running them would execute a filter in the
    gitlink's nested .git, outside the container. The refusal carries the same
    protected / outside-Touch-only classification the listing it preempts would
    have given the gitlink's path, so it is never a weaker report."""
    gl = gitlink_problems(wt)
    if gl:
        out = []
        for line in gl:
            path = line.partition(" is a gitlink")[0]
            if any(path.startswith(p) for p in PROTECTED):
                out.append(path + " (protected)")
            elif not in_scope(path, touch):
                out.append(path + " (outside Touch only)")
            out.append(line)
        return out
    bad = [f"{p} (git state hides changes)" for p in git_state_problems(wt)]
    try:
        files = changed_files(wt, base)
    except ObjectsUnverified as e:
        # Each line named, as git state is, and the checks below still run on
        # the listing git gave: it can only add violations to a refusal.
        sfx = " (git state hides changes)"
        bad += [p if p.endswith(sfx) else p + sfx for p in e.problems]
        files = e.files
    except subprocess.CalledProcessError as e:
        # A check that cannot see the diff refuses (PLAN-v3 §7.6).
        why = ((e.stderr or "").strip().splitlines() or ["no stderr"])[0]
        return bad + [f"{' '.join(e.cmd)} failed (exit {e.returncode}): {why} (cannot list changed files)"]
    own = f"nucleus/v3/verdicts/{card_id}.md"
    exempt = False
    if pre_head and card_id and gate_committed(wt, base, own, card_id, pre_head, ledger):
        exempt = not changed_since(wt, pre_head, own)
        if not exempt and own not in files:
            # Deleting it, or restoring the base version, leaves no base...HEAD change.
            bad.append(own + " (protected)")
    for f in files:
        if f == own and exempt:
            continue
        if any(f.startswith(p) for p in PROTECTED):
            bad.append(f + " (protected)")
        elif not in_scope(f, touch):
            bad.append(f + " (outside Touch only)")
    return bad


def stray_commits(card_id, branch, since):
    """Commits naming this card on any branch but its own: the worker wrote outside its worktree.
    A failed git log is one entry naming the failure, never []: an empty listing
    would read as "no stray commits" and the run would go on. stderr stays out
    of the parsed lines (run() folds it in, which only by accident made an
    "unknown revision 'card/v3-<ID>'" error match the card id)."""
    cmd = [GIT, "log", "--branches", "--not", branch, f"--since=@{int(since)}", "--format=%h %s"]
    p = subprocess.run(cmd, cwd=ROOT, env=git_env(), capture_output=True, text=True, encoding="utf-8", errors="replace")
    if p.returncode != 0:
        why = (p.stderr.strip().splitlines() or ["no stderr"])[0]
        return [f"{' '.join(cmd)} failed (exit {p.returncode}): {why} (cannot list commits; treating as stray)"]
    return [l for l in p.stdout.splitlines() if card_id in l]


def symref_problems(wt):
    """One line per symbolic ref under refs/heads ([] when there are none):
    a symref there is nothing this repository's automation makes — branches
    are plain refs, loose or packed — but a file a contained worker can write,
    because refs/heads/card is the mask's writable ref exception (rework R7).
    This runner's own git runs outside every container and writes through one:
    the measured attack (verdict X-6-F1-F1-F2-F1-F2 R9) planted `ref:
    refs/heads/nucleus/v3-scaffold` in refs/heads/card/v3-<a later card>, that
    run passed, and the operator's next `run_card <later card> --base
    card/v3-<stack>` moved the scaffold with the runner's own `worktree add
    -B` before the run's ref snapshot was taken. So main() refuses before that
    call, the startup gate and every refs_moved check refuse again (a plant
    that appears mid-run never reaches the next outside git call that could
    follow it), and a failed listing is one line, never a silent [].
    R10 adds the symlink form: this listing never reports a filesystem
    symlink named as a ref (the ref walk stats the entry and fails), while
    git resolves one by readlink and follows it on read and write — the
    measured `worktree add -B` moved the scaffold through a link planted in
    refs/heads/card — so the same checks also walk refs/heads on disk and
    refuse any symlink under it, the directory itself included."""
    cmd = [GIT, "for-each-ref", "--format=%(refname)%00%(symref)", "refs/heads"]
    p = subprocess.run(cmd, cwd=wt, env=git_env(), capture_output=True, text=True, encoding="utf-8", errors="surrogateescape")
    if p.returncode != 0:
        why = (p.stderr.strip().splitlines() or ["no stderr"])[0]
        return [f"{' '.join(cmd)} failed (exit {p.returncode}): {why} (cannot check for symbolic refs under refs/heads)"]
    out = []
    for l in p.stdout.splitlines():
        name, _, sym = l.partition("\0")
        if name and sym:
            out.append(f"symbolic ref {name} -> {sym} (a write made through it by outside git would land on {sym}; verdict X-6-F1-F1-F2-F1-F2 R9)")
    # R10: the listing above is blind to the symlink form, so the ref store is
    # also walked on disk. A git that cannot name its own common dir, or a walk
    # that cannot read it, is one line, never a silent pass; a refs/heads that
    # is not there at all is every ref packed, with nothing under it to walk.
    cmd = [GIT, "rev-parse", "--path-format=absolute", "--git-common-dir"]
    p = subprocess.run(cmd, cwd=wt, env=git_env(), capture_output=True, text=True)
    if p.returncode != 0:
        why = (p.stderr.strip().splitlines() or ["no stderr"])[0]
        return [f"{' '.join(cmd)} failed (exit {p.returncode}): {why} (cannot walk refs/heads for symlinks)"]
    heads = os.path.join(p.stdout.strip(), "refs", "heads")
    if os.path.islink(heads):
        out.append(f"symlink refs/heads -> {os.readlink(heads)} (for-each-ref does not list it; every loose branch ref would be read and written through it; verdict X-6-F1-F1-F2-F1-F2 R10)")
    elif os.path.lexists(heads):
        errs = []
        for dirpath, dirnames, filenames in os.walk(heads, onerror=errs.append):
            for n in sorted(dirnames + filenames):
                path = os.path.join(dirpath, n)
                if os.path.islink(path):
                    out.append(f"symlink refs/heads/{os.path.relpath(path, heads)} -> {os.readlink(path)} (for-each-ref does not list it; a write made through it by outside git would land on its target; verdict X-6-F1-F1-F2-F1-F2 R10)")
        out.extend(f"cannot walk refs/heads for symlinks ({e})" for e in errs)
    return out


def head_symref_problem(wt, branch):
    """[] when the worktree's HEAD is a symbolic ref to exactly
    refs/heads/<branch>, else one line naming what it is instead. The
    worktree's own gitdir is a writable exception (a commit must land), so a
    contained worker can repoint HEAD itself; every outside git read in the
    worktree then follows it (rev-parse HEAD, diff base...HEAD — symbolic-ref
    dereferences the whole chain, so HEAD -> refs/heads/card/v3-<id> ->
    elsewhere is caught as well), and an outside write through it lands on the
    ref it names: the verdict's run C (X-6-F1-F1-F2-F1-F2 R9) wrote `ref:
    refs/heads/nucleus/v3-scaffold` into <gitdir>/HEAD, the run passed, and
    the gate's later commit in that worktree moved the scaffold. This runner
    refuses one before its own git follows HEAD — the startup gate, every
    refs_moved check, and the end record's read — and the gate's own commit
    needs its own check, which is the orchestrator's to add (outside Touch
    only, per the verdict). A detached HEAD, or a git that cannot answer, is
    refused the same way: the branch is never assumed.
    R10 adds the symlink form: the HEAD file itself can be a symlink (the
    gitdir is writable inside), and one whose readlink text names exactly
    the card branch is the shape the symbolic-ref check alone would accept —
    every read and write of the file goes through the link, so one is
    refused before symbolic-ref reads through it."""
    # R10: the HEAD file itself can be a symlink, and one whose readlink text
    # names exactly the card branch is the shape the symbolic-ref check below
    # would accept — every read and write of the file goes through the link.
    # (--git-dir is pure path arithmetic; --git-path HEAD is not: it resolves
    # HEAD as a ref and returns the target's path, past the symlink to judge.)
    cmd = [GIT, "rev-parse", "--path-format=absolute", "--git-dir"]
    p = subprocess.run(cmd, cwd=wt, env=git_env(), capture_output=True, text=True)
    if p.returncode != 0:
        why = (p.stderr.strip().splitlines() or ["no stderr"])[0]
        return [f"{' '.join(cmd)} failed (exit {p.returncode}): {why} (cannot check the worktree's HEAD for a symlink)"]
    head_path = os.path.join(p.stdout.strip(), "HEAD")
    if os.path.islink(head_path):
        return [f"the worktree's HEAD is a symlink -> {os.readlink(head_path)} (every outside read and write of HEAD would go through it onto its target; verdict X-6-F1-F1-F2-F1-F2 R10)"]
    want = f"refs/heads/{branch}"
    p = subprocess.run([GIT, "symbolic-ref", "HEAD"], cwd=wt, env=git_env(), capture_output=True, text=True)
    if p.returncode == 0:
        got = p.stdout.strip()
        if got == want:
            return []
        return [f"HEAD is a symbolic ref to {got or '(nothing)'}, not {want} (a write made through it by outside git would land on {got or 'nothing'}; verdict X-6-F1-F1-F2-F1-F2 R9)"]
    why = (p.stderr.strip().splitlines() or ["no stderr"])[0]
    return [f"git symbolic-ref HEAD failed (exit {p.returncode}): {why} (cannot confirm the worktree's HEAD is {want}; verdict X-6-F1-F1-F2-F1-F2 R9)"]


def ref_snapshot(wt):
    """{refname: oid} for every ref, read in the card worktree (which shares the
    ref store with ROOT). A failed git raises, as git_paths does: an empty
    snapshot would read as "nothing to compare". refs/stash is left out, because
    other sessions on this machine push and drop it at any time. A refname
    cannot hold a control character, so one line per ref with a NUL before the
    oid parses every name."""
    cmd = [GIT, "for-each-ref", "--format=%(refname)%00%(objectname)"]
    p = subprocess.run(cmd, cwd=wt, env=git_env(), capture_output=True, text=True, encoding="utf-8", errors="surrogateescape")
    if p.returncode != 0:
        raise subprocess.CalledProcessError(p.returncode, cmd, p.stdout, p.stderr)
    refs = dict(l.split("\0", 1) for l in p.stdout.splitlines() if l)
    refs.pop("refs/stash", None)
    return refs


def ref_violations(wt, before, branch, pre_head):
    """Ref changes since the snapshot `before` that the runner refuses: entries
    "<ref>: <old|(none)> -> <new|(deleted)> <why>", one per ref and rule.

    The literal rule, "any ref but refs/heads/<branch> changed", would refuse
    most runs. This repository's ref store is shared by every worktree, and refs
    move legitimately while a card runs: v2 and other v3 runners commit to their
    card branches and reset them (`worktree add -B`), merge passes create
    scratch/passN and fast-forward nucleus/v3-scaffold, pushes and fetches move
    refs/remotes/origin/*, and other sessions push and drop refs/stash. So only
    changes this run can be blamed for, or that no automation may make, count:
    - R1 (taint): a ref whose new value reaches a commit this run's worker made,
      i.e. one on the card branch now that pre_head does not reach;
    - R2 (protected): any change to refs/heads/main, refs/tags/*, refs/notes/*
      or refs/replace/*, and a deletion or non-fast-forward of refs/heads/nucleus/*.
    A merge pass's fast-forward of nucleus/v3-scaffold passes both: it is a
    fast-forward, and it cannot carry this card's commits before its gate.

    This closes the accidental and rationalised ref writes and the plain verbs.
    A worker with a shell can still write a ref that is neither attributable nor
    protected (a non-fast-forward of another card branch, made at a commit it did
    not make); since rework R7 the container's mask refuses ref writes outside
    refs/heads/card outright, so what is left for these rules is the mask's own
    card/* directory and every write made outside a container (concurrent
    automation included). Any git failure is one entry naming the command, never
    a pass.

    The rules read ancestry through commit objects, and a forged one can bend
    it (X-6-F1-F2-F3-F1 Finding 2). A range's excluded side is computed through
    the same forged parents, so two forgeries forming a cycle hide from
    old...new (X-6-F1-F2-F3-F1-F3 Finding 1). So before any ancestry read,
    every commit in the full ancestry of pre_head, own and each changed ref's
    old and new is listed with no excluded side and hash-checked: the first
    forged commit on any path is reached through honest links, so it is listed
    and fails its hash. On a failure R1 and the fast-forward test are judged
    for no ref; the rules that need no ancestry still fire. The verify_objects
    calls over pre_head...own and old...new stay, to name the ref a forgery
    sits under. The residual is the same-uid race between verify and read, as
    for every verify_objects consumer."""
    def git(*args):
        cmd = [GIT, *args]
        p = subprocess.run(cmd, cwd=wt, env=git_env(), capture_output=True, text=True, encoding="utf-8", errors="replace")
        if p.returncode not in ((0, 1) if args[0] == "merge-base" else (0,)):
            raise subprocess.CalledProcessError(p.returncode, cmd, p.stdout, p.stderr)
        return p

    def reaches(a, b):  # merge-base --is-ancestor exits 0 (yes), 1 (no), or fails
        return git("merge-base", "--is-ancestor", a, b).returncode == 0

    own = f"refs/heads/{branch}"
    bad = []
    try:
        after = ref_snapshot(wt)
        # W is listed even when no ref moved, so a bad pre_head always fails here.
        worker = git("rev-list", own, f"^{pre_head}", "--").stdout.split()
        # The listing is trusted only once its objects verify; it runs first
        # only so that a bad pre_head is still named as rev-list's failure (as
        # in changed_files). Without a trusted W, R1 cannot be judged: fail closed.
        probs = verify_objects(wt, pre_head, own)
        if probs:
            return [f"{own}: worker commits unverifiable: {l}" for l in probs]
        # One listing with no negative side (no ^, no ...), so no forged parent
        # can exclude a forged commit from it; a failed listing is a problem,
        # never []. Nothing is cached: every call lists and verifies afresh.
        tips = {pre_head, own}
        for ref in set(before) | set(after):
            if before.get(ref) != after.get(ref):
                tips.update(v for v in (before.get(ref), after.get(ref)) if v)
        try:
            d = pathlib.Path(tempfile.mkdtemp())
        except OSError:
            unverified = ["ref_violations: cannot create a temporary directory (cannot verify objects)"]
        else:
            try:
                p = subprocess.run([GIT, "rev-list", *sorted(tips), "--"], cwd=wt, env=git_env(), capture_output=True, text=True)
                if p.returncode:
                    unverified = [f"ref_violations: git rev-list failed (exit {p.returncode}; cannot verify objects)"]
                else:
                    unverified = _verify_ids(wt, "ref_violations", p.stdout.split(), d)
            finally:
                shutil.rmtree(d, ignore_errors=True)
        bad.extend(f"refs: objects fail verification: {l}" for l in unverified)
        for ref in sorted(set(before) | set(after)):
            old, new = before.get(ref), after.get(ref)
            if old == new or ref == own:
                continue
            move = f"{ref}: {old or '(none)'} -> {new or '(deleted)'}"
            # The rules that need no ancestry fire whatever the objects say.
            if ref == "refs/heads/main" or ref.startswith(("refs/tags/", "refs/notes/", "refs/replace/")):
                bad.append(f"{move} (protected: may not change)")
            elif ref.startswith("refs/heads/nucleus/") and old and not new:
                bad.append(f"{move} (protected: nucleus/* may not be deleted)")
            # R1 and the fast-forward test are never asked of objects that
            # fail: their answer is the lie. A deleted ref has nothing to walk.
            probs = verify_objects(wt, old or pre_head, new) if new else []
            if probs:
                bad.extend(f"{move} objects fail verification: {l}" for l in probs)
                continue
            if unverified:
                continue
            hit = next((w for w in worker if reaches(w, new)), None) if new else None
            if hit:
                bad.append(f"{move} carries this run's commit {hit[:10]}")
            if ref.startswith("refs/heads/nucleus/") and old and new and not reaches(old, new):
                bad.append(f"{move} (protected: nucleus/* may move only as a fast-forward)")
    except subprocess.CalledProcessError as e:
        why = ((e.stderr or "").strip().splitlines() or ["no stderr"])[0]
        return [f"{' '.join(e.cmd)} failed (exit {e.returncode}): {why} (cannot check refs; treating as changed)"]
    return bad


def parse_tokens(log_path):
    tot = {"input": 0, "output": 0, "reasoning": 0}
    session = None
    for line in log_path.read_text().splitlines():
        try:
            ev = json.loads(line)
        except json.JSONDecodeError:
            continue
        session = session or ev.get("sessionID")
        part = ev.get("part") or {}
        toks = part.get("tokens")
        if ev.get("type") == "step_finish" and isinstance(toks, dict):
            for k in tot:
                tot[k] += int(toks.get(k, 0) or 0)
    return tot, session


_GIT_DIRS = {}


def git_dirs(wt):
    """The absolute paths of wt's git common dir (the object and ref store every
    worktree of that repository shares) and of wt's own git dir, as a (common,
    gitdir) pair; a side is None when git cannot name it. One trusted-path git
    call per directory per process, cached: the container's writable-exception
    list needs it on every spawn. A None common dir means no exception is made
    for the repository, so a worker in that directory cannot commit — it fails
    closed, loudly. gitdir is the linked worktree's own directory (HEAD and the
    index live there); for a primary checkout it equals the common dir, and then
    nothing extra is granted (X-6-F1-F1-F2-F1-F2 rework R2): its HEAD and index
    sit under the read-only bind, so a commit inside the container fails loudly
    rather than the whole shared dir being handed back writable."""
    wt = str(pathlib.Path(wt).resolve())
    if wt not in _GIT_DIRS:
        p = subprocess.run([GIT, "rev-parse", "--path-format=absolute", "--git-common-dir", "--git-dir"], cwd=wt, env=git_env(), capture_output=True, text=True)
        out = (p.stdout.splitlines() + ["", ""])[:2] if p.returncode == 0 else ["", ""]
        _GIT_DIRS[wt] = tuple(s if s.startswith("/") else None for s in out)
    return _GIT_DIRS[wt]


def ensure_card_ref_dir(wt):
    """Create the card branches' ref directory, <common>/refs/heads/card, when it
    is missing, and return it; None when wt names no repository (git_dirs) or
    the directory cannot be made.

    The container's writable exception names this directory, not refs/
    (X-6-F1-F1-F2-F1-F2 rework R7), and a mask never binds a directory that does
    not exist: the setup shell skips it, and every commit inside the container
    would fail on the read-only bind, loudly. The directory is missing exactly
    when every card ref is packed (`git pack-refs --all` prunes it, measured),
    and no shipped script packs refs mid-run, so main() creates it once, before
    the first container, for the same reason it creates TARGET_DIR/<id>. A
    failure to create it changes nothing: the bind is skipped and the worker's
    first commit refuses, never an unmasked run."""
    common, _ = git_dirs(wt)
    if common is None:
        return None
    ref_dir = pathlib.Path(common) / "refs" / "heads" / "card"
    try:
        ref_dir.mkdir(parents=True, exist_ok=True)
    except OSError:
        return None
    return ref_dir


def mask_env(env, cwd=None, keep_runtime=False):
    """env plus the NV3_* variables CONTAIN_SETUP reads: what to hide under an
    empty tmpfs, what to bind read-only, which directories to bind back writable
    from the private read-write view of $HOME it takes first, which paths to
    bind read-only after that writable loop, and the binary and ids its stages
    use. The values are this runner's own paths (module constants and cwd),
    never worker input, so a payload cannot reshape its own mask by editing them
    later: the setup shell ran before it started, and it has no capability to
    mount. keep_runtime drops the /run/user/<uid> mask only — a `Container:
    podman` card's opt-in (Work 5); ~/.ssh stays hidden either way.

    The git exceptions are an allow-list (rework R2): only the common git dir's
    objects/, logs/ and refs/heads/card (rework R7: the card branches'
    directory alone — a whole writable refs/ let a worker fast-forward the
    scaffold and point the next gate's extract at its own commit) and the
    worktree's own gitdir are bound writable (a commit still lands), while
    wt/.git, that gitdir's commondir and gitdir files, and opencode's bin
    (whose rg an uncontained opencode would run) go into NV3_RO_AFTER, which the
    setup applies after the writable loop so the read-only binds stack on top of
    the exceptions. Missing paths are skipped by the setup shell (test -e), so a
    checkout without them still runs; refs/heads/card is created runner-side by
    ensure_card_ref_dir (main) when every card ref is packed, for the same
    reason."""
    hide = [pathlib.Path.home() / ".ssh"]
    if not keep_runtime:
        hide.insert(0, pathlib.Path(f"/run/user/{os.getuid()}"))
    rw = [p for p in (CARGO_REGISTRY, CARGO_GIT, CARGO_DENY_DB, OPENCODE_DATA) if p.is_dir()]
    ro_after = [OPENCODE_DATA / "bin"] if (OPENCODE_DATA / "bin").is_dir() else []
    if cwd is not None:
        wt = pathlib.Path(cwd).resolve()
        rw.append(wt)
        common, gitdir = git_dirs(wt)
        if common is not None:
            # refs/heads/card alone (rework R7), never refs/: every other ref,
            # the scaffold's included, stays read-only inside the container.
            rw += [p for p in (pathlib.Path(common) / n for n in ("objects", "refs/heads/card", "logs")) if p.is_dir()]
        if gitdir is not None and gitdir != common:
            rw.append(pathlib.Path(gitdir))
        if (wt / ".git").exists():
            ro_after.append(wt / ".git")
        if gitdir is not None:
            ro_after += [pathlib.Path(gitdir) / n for n in ("commondir", "gitdir")]
        # The worktree's name is the card id (WT_ROOT / card_id), so the shared
        # target dir's per-card subdirectory is the exception, not the whole dir.
        target = TARGET_DIR / wt.name
        if target.is_dir():
            rw.append(target)
    e = dict(env)
    e["NV3_HIDE"] = " ".join(str(p) for p in hide)
    e["NV3_RO"] = str(LEDGER_DIR) if LEDGER_DIR.is_dir() else ""
    e["NV3_RW"] = " ".join(dict.fromkeys(str(p) for p in rw))
    e["NV3_RO_AFTER"] = " ".join(dict.fromkeys(str(p) for p in ro_after))
    e["NV3_UNSHARE"] = str(UNSHARE)
    e["NV3_MOUNT"] = str(MOUNT)
    e["NV3_UMOUNT"] = str(UMOUNT)
    e["NV3_UID"] = str(os.getuid())
    e["NV3_GID"] = str(os.getgid())
    return e


def containment_problem():
    """Why opencode and the Acceptance commands cannot be contained on this host, or
    None if they can.

    Fails closed: main() refuses the card on any answer but None and never falls
    back to the group kill, which reaches no real tool shell. Everything the
    container relies on is checked by running it, so a host with unprivileged user
    namespaces switched off (a sysctl, AppArmor, a container's seccomp or masked
    /proc), a trusted path without unshare or mount, or a kernel that refuses the
    two-stage form's mounts is named here, before the worktree is touched. Enabling
    any of them needs root and is the owner's call."""
    if UNSHARE is None:
        return f"unshare (util-linux) is not in the trusted path ({CS_PATH})"
    if MOUNT is None or UMOUNT is None:
        missing = "mount (util-linux)" if MOUNT is None else "umount (util-linux)"
        return f"{missing} is not in the trusted path ({CS_PATH})"
    if not hasattr(os, "pidfd_open"):
        return "this Python has no os.pidfd_open (kill_child waits on the namespace's init with it)"
    me = os.getpid()
    if not pathlib.Path(f"/proc/{me}/task/{me}/children").exists():
        return f"/proc/{me}/task/{me}/children is missing (a kernel without CONFIG_PROC_CHILDREN; kill_child finds the namespace's init there)"
    head = " ".join(contain_argv()[:8])
    scratch = tempfile.mkdtemp(prefix="nv3-contain-probe-")
    (pathlib.Path(scratch) / "nv3-alt").mkdir()
    try:
        # The probe's container carries the masks (the runtime dir among them), so
        # a host where the setup shell cannot run is refused here, in one go with
        # everything else the container needs, not discovered mid-run.
        (pathlib.Path(scratch) / "marker").write_text("x")
        env = mask_env(dict(os.environ, TMPDIR=scratch))
        p = subprocess.run([*contain_argv(), "sh", "-c", CONTAIN_PROBE], env=env, stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=30)
    except (OSError, subprocess.SubprocessError) as e:
        shutil.rmtree(scratch, ignore_errors=True)
        return f"{head} sh failed: {e}"
    shutil.rmtree(scratch, ignore_errors=True)
    want = f"1 {os.geteuid()} {os.getegid()} sh CapEff=0000000000000000 runhide=0"
    if p.returncode or p.stdout.strip() != want:
        why = (p.stderr or "").strip().splitlines() or ["no stderr"]
        return f"{head} sh: exit {p.returncode}, inside it printed {p.stdout.strip()!r} (want {want!r}): {why[0]}"
    return None


def container_init(pid):
    """A pidfd for the init of the container `unshare` process `pid` started, or None.

    One read of unshare's own children file, not a process walk. None means unshare
    has not forked yet, so a SIGKILL to its group stops it from ever forking, or its
    init is gone and with it the namespace. The children's pid cannot be reused while
    unshare lives unreaped; once unshare reaps it the window before pidfd_open is a
    full pid wrap within microseconds, and the cost is only a longer wait."""
    try:
        kids = pathlib.Path(f"/proc/{pid}/task/{pid}/children").read_text().split()
        return os.pidfd_open(int(kids[0])) if kids else None
    except (OSError, ValueError):
        return None


def kill_child(proc):
    """End a container, opencode's or an Acceptance command's, and return only when
    every process in it is dead.

    proc is unshare (CONTAIN), the leader of its own process group, with the
    namespace's init (opencode, or an Acceptance command's /bin/sh) in that group
    unless it moved itself. Every process the init starts is in the namespace,
    whatever session or group it moved to.
    Measured in verdict X-6-F1-F1-F2: real tool shells leave the group, so the group
    kill alone never reached them. The killpg's job now is the init.

    When this returns the namespace is empty, by kernel semantics:
    - unshare exited by itself (opencode's normal exit): unshare only returns after
      reaping the init, and an init's exit SIGKILLs every member and waits for them
      (zap_pid_ns_processes) before its parent is notified;
    - unshare was killed here: it dies alongside the init, so reaping it proves
      nothing. The init can take many milliseconds to exit (the namespace is only
      emptied at the end of that) and a member still runs meanwhile. A pidfd on the
      init becomes readable after that same step, so this waits on it before
      anything reads the branch.
    A member stuck in uninterruptible sleep holds this wait, as it would hold
    `wait()` on any child: the run hangs with its range open, which fails closed.
    Residual: if something else SIGKILLs unshare, the attempt looks like a normal
    exit, and --kill-child kills the init a moment after the runner sees it.

    Called after every attempt, including one where opencode exited by itself,
    because a child sharing the leader's group (no container, or the suite's
    no-op shim) keeps the group alive after the leader exits. Safe on a child that
    already exited: the group outlives its reaped leader while any member is alive,
    ESRCH means it is already empty, and `wait()` on a reaped child returns at once.

    Idempotent per child. Once the leader is reaped and the group has emptied,
    its pid can become an unrelated job's pgid. main()'s finally runs after the
    acceptance commands, up to 60 minutes per command, so a second killpg there
    could SIGKILL that job. So the first call marks the Popen, once killpg has
    returned or raised, and a later call skips killpg once the leader has been
    reaped. A leader still alive pins its pid, so that call kills again rather than
    wait forever on a child a signal kept this function from killing. The mark comes
    after the killpg so that a SIGTERM landing just before it leaves the mark unset
    and the finally's call still kills (verdict X-6-F1-F1-F2 F1).

    Residual: the else branch's first call follows its poll()'s reap at once, so a
    wrong kill there, or in a repeat after a SIGTERM between killpg and the mark,
    needs a full pid wrap within microseconds."""
    if not getattr(proc, "group_killed", False) or proc.poll() is None:
        if getattr(proc, "init_pidfd", None) is None:
            proc.init_pidfd = container_init(proc.pid)
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass  # ESRCH: the group is already empty
        except PermissionError:
            # Deliberately not swallowed. EPERM means no member of the group may
            # be signalled: a pgid reused by another user's process, or (by kernel
            # semantics, not run here) a group whose only remaining members run as
            # another uid, like a backgrounded sudo. Neither is ours to ignore. The
            # run crashes with pass unset. After a normal exit the mark makes the
            # finally's call skip killpg, so the end record is still written. If
            # opencode itself is alive the finally's call raises again and no end
            # record is written: the range stays open, which counts every later
            # commit as a worker's, so that also fails closed.
            proc.group_killed = True
            raise
        proc.group_killed = True
    proc.wait()
    # On the instance, not a local: a SIGTERM during this wait raises out of here and
    # the finally's call must finish it.
    fd = getattr(proc, "init_pidfd", None)
    if fd is not None:
        select.select([fd], [], [])
        proc.init_pidfd = None
        os.close(fd)


def spawn_contained(argv, cwd, env, keep_runtime=False, **popen_args):
    """Start argv in a new container (contain_argv) with a fresh TMPDIR and the
    NV3_* mask variables, as the leader of its own process group, and return its
    Popen. end_container ends it. keep_runtime is the podman opt-in passed
    through to mask_env (Work 5).

    The TMPDIR is per container because contained PIDs restart near 1, so paths keyed
    on the process id (bench/nbench's and spikes/e1-*'s `std::process::id()` scratch
    dirs in the temp dir) collide across containers: at equal PIDs 5 of 8 concurrent
    contained nbench test runs failed, and 0 of 8 with a TMPDIR each (verdict
    X-6-F1-F1-F2-F1 F3). It is under the runner's own temp dir, so outside the
    worktree, and nothing in the container can outlive its removal.

    stdin is /dev/null for a second reason beyond a closed stdin being the rule here:
    a process group that is not the terminal's foreground group stops on a terminal
    read (SIGTTIN), which would hold a run started from a terminal for good."""
    tmp = tempfile.mkdtemp(prefix="nv3-container-")
    # The setup shell's scratch mountpoint for the private read-write view of
    # $HOME: created here, trusted-path binaries only inside, and the whole
    # directory goes when the container does.
    (pathlib.Path(tmp) / "nv3-alt").mkdir()
    try:
        proc = subprocess.Popen([*contain_argv(), *argv], cwd=cwd, env=mask_env(dict(env, TMPDIR=tmp), cwd=cwd, keep_runtime=keep_runtime), stdin=subprocess.DEVNULL, process_group=0, **popen_args)
    except BaseException:
        shutil.rmtree(tmp, ignore_errors=True)
        raise
    proc.tmpdir = tmp
    return proc


def end_container(proc):
    """kill_child, then remove the container's TMPDIR. Idempotent, like kill_child: a
    SIGTERM raising out of either leaves main()'s finally to finish the rest. A removal
    that fails (a worker's unwritable directory) is a warning, not a failed run."""
    kill_child(proc)
    tmp = getattr(proc, "tmpdir", None)
    if tmp is not None:
        shutil.rmtree(tmp, ignore_errors=True)
        if os.path.exists(tmp):
            print(f"warning: cannot remove the container's TMPDIR {tmp}", flush=True)
        proc.tmpdir = None


def finish_contained(proc, timeout):
    """Wait for a spawn_contained command started with text pipes, end its container
    and return (exit code, stdout + stderr), the shape run() returns for gate_passed
    and failure_text. Nothing of the command is alive when this returns or raises.

    unshare passes on its init's exit code and adds no output. Past the timeout this
    raises subprocess.TimeoutExpired, as subprocess.run does, after the same end path
    as opencode: subprocess.run's own kill would end unshare alone and not wait for
    the init, so a member could still run while the runner reads the branch."""
    try:
        stdout, stderr = proc.communicate(timeout=timeout)
    finally:
        end_container(proc)
    return proc.returncode, stdout + stderr


def _relay(child, fh):
    """Append the container child's stdout to fh as it arrives (the attempt log).

    cards/logs is read-only inside the container (X-6-F1-F1-F2-F1-F2 Work 3), and a
    write through an inherited descriptor onto a read-only mount fails with EROFS,
    so the runner writes the attempt log itself, through its own descriptor, from
    the pipe the child's stdout is: the worker cannot touch the log at all, and the
    loop's stall detection keeps reading the file this thread flushes. EOF is
    guaranteed once end_container killed the child, so a join after the attempt
    never waits long."""
    try:
        while True:
            b = os.read(child.stdout.fileno(), 65536)
            if not b:
                break
            fh.write(b)
            fh.flush()
    except (OSError, ValueError):
        pass


def _sigterm(signum, frame):
    # SIGTERM's default action skips main()'s finally, and with it the kill
    # and the ledger's end record.
    raise SystemExit(128 + signum)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("card")
    ap.add_argument("--base", default="nucleus/v3-scaffold")
    ap.add_argument("--effort", default="high")
    ap.add_argument("--attempts", type=int, default=3)
    ap.add_argument("--model", default="zai-coding-plan/glm-5.3")
    ap.add_argument("--min-free-gb", type=float, default=MIN_FREE_GB, help="refuse to start an attempt below this much free disk")
    ap.add_argument("--keep", action="store_true", help="reuse an existing worktree and branch")
    ap.add_argument("--trust-existing", action="store_true", help="with --keep and no trust ledger, or one whose ranges a rebase or amend left behind: trust the branch as it is (after inspecting it); the latter's ledger is moved aside. Ignored with an intact ledger")
    args = ap.parse_args()

    card_path = pathlib.Path(args.card)
    card_path = card_path if card_path.is_absolute() else (pathlib.Path.cwd() / card_path).resolve()
    card_id, touch, accept, container = parse_card(card_path)
    err = validate_card(touch, accept)
    if err:
        sys.exit(f"card {card_id}: {err} (PLAN-v3 §7.2)")
    # The runner's git runs outside every container, so it must be the trusted
    # path's binary or none at all: a planted git on PATH is the same forgery
    # route as a planted unshare (X-6-F1-F1-F2-F1-F2 Work 4). Refused by name,
    # never fallen back, before anything is touched.
    if GIT is None:
        sys.exit(f"[{card_id}] git is not in the trusted path ({CS_PATH}); not starting (nothing was changed)")
    # Before anything touches the worktree: a run that cannot contain its worker
    # never starts. There is no fallback to the group kill (kill_child).
    why = containment_problem()
    if why:
        sys.exit(f"[{card_id}] cannot contain opencode, so not starting (nothing was changed): {why}. Unprivileged user namespaces are needed; enabling them needs root and is the owner's call.")
    # The podman opt-in (Work 5): only the runtime-dir mask comes off, only for
    # this card, and the run's output says so. An opt-in card's verdict needs the
    # Gate-session spot-check (podman run -v can mount the worktree).
    bus = container == "podman"
    if bus:
        print(f"[{card_id}] Container: podman: the runtime dir /run/user/{os.getuid()} stays mounted for this card (the user manager's bus is reachable; podman-only approval)", flush=True)

    # R9 (verdict X-6-F1-F1-F2-F1-F2): refs/heads/card is writable inside the
    # container, and a file there can be a symbolic ref. The worktree add -B
    # below writes refs/heads/<branch> through one onto its target — the
    # measured attack moved nucleus/v3-scaffold exactly that way, on the next
    # card's run, before that run's ref snapshot — so any symref under
    # refs/heads is refused here, before any worktree git runs at all and
    # before anything is changed. Nothing is cleaned: the operator decides.
    sym = symref_problems(ROOT)
    if sym:
        sys.exit(f"[{card_id}] a symbolic ref under refs/heads; not starting (worktree add -B would write through it onto its target; verdict X-6-F1-F1-F2-F1-F2 R9; nothing was changed):\n" + "\n".join(sym))

    wt = WT_ROOT / card_id
    branch = f"card/v3-{card_id}"
    ledger = ledger_path(card_id)
    WT_ROOT.mkdir(parents=True, exist_ok=True)
    if wt.exists() and not args.keep:
        run([GIT, "worktree", "remove", "--force", str(wt)], ROOT)
        shutil.rmtree(wt, ignore_errors=True)
    kept = wt.exists()
    if not kept:
        rc, out = run([GIT, "worktree", "add", "-B", branch, str(wt), args.base], ROOT)
        if rc:
            sys.exit(out)
        # A recreated branch starts a new ledger; the old one is kept for the record.
        if ledger.exists():
            ledger_move_aside(ledger, card_id)
    # R9: with the worktree in place, both plants are refused before anything
    # below reads it (--trust-existing's inspection included): a symref under
    # refs/heads, and a worktree HEAD that is not the card branch. The scan
    # above cleared the ref store; this catches what a kept worktree carries
    # (its gitdir is writable inside the container) and anything that landed
    # between the two checks. Every later outside git call of the run — the
    # ledger and trust reads, pre_head, the diffs and rev-lists — sits behind
    # this gate, and refs_moved re-checks after every attempt.
    sym = symref_problems(wt) + head_symref_problem(wt, branch)
    if sym:
        sys.exit(f"[{card_id}] a symbolic ref under refs/heads, or a worktree HEAD that is not {branch}; not starting (this runner's own git would follow it onto another ref; verdict X-6-F1-F1-F2-F1-F2 R9; nothing was cleared):\n" + "\n".join(sym))
    # Before anything else reads or runs in the worktree, --trust-existing's
    # inspection included: a run on a repository whose git state hides changes
    # never starts (scope_violations would refuse every attempt anyway). A
    # gitlink is named first (rework R3): no status or diff of the worktree may
    # run before it is gone.
    state = gitlink_problems(wt) + git_state_problems(wt)
    if state:
        sys.exit(f"[{card_id}] git state hides changes; not starting (nothing was cleared):\n" + "\n".join(state))

    def trust_head():
        # The operator's --trust-existing: a closed range at HEAD, so nothing
        # on the branch now counts as a worker's commit.
        _, head = run([GIT, "rev-parse", "HEAD"], wt)
        trusted = uuid.uuid4().hex
        ledger_append(ledger, {"run": trusted, "start": head.strip(), "t": time.time(), "trust-existing": True})
        ledger_append(ledger, {"run": trusted, "end": head.strip(), "t": time.time()})
        return head.strip()

    if kept and ledger.exists():
        # A rebase or amend since the ledger's runs gives their commits new ids
        # in no range, so a forged verdict among them would read as the gate's.
        gone = ledger_rewritten(wt, ledger)
        if gone and not args.trust_existing:
            sys.exit(f"[{card_id}] the branch was rewritten since its ledger's runs (ends no longer in HEAD's history: {', '.join(gone)}); rerun without --keep, or pass --trust-existing after inspecting the branch")
        if gone:
            # Old ranges name commits no longer on the branch; kept, they would
            # make worker_commits fail once those objects are pruned.
            aside = ledger_move_aside(ledger, card_id)
            head = trust_head()
            print(f"[{card_id}] --trust-existing: {branch} rewritten since its ledger; trusted as is at {head} (old ledger moved to {aside})", flush=True)
        elif args.trust_existing:
            print(f"[{card_id}] --trust-existing ignored: the ledger is intact", flush=True)
    if kept and not ledger.exists():
        # A worktree from before the ledger: nothing says which of its commits a
        # worker made, so a verdict-subject commit on it cannot be told from a forgery.
        rc, subjects = run([GIT, "log", "--format=%s", f"{args.base}..HEAD"], wt)
        verdict_subject = rc or any(l.startswith(f"nucleus v3: {card_id} verdict ") for l in subjects.splitlines())
        if args.trust_existing:
            head = trust_head()
            print(f"[{card_id}] --trust-existing: {branch} at {head} trusted as is (recorded in {ledger})", flush=True)
        elif verdict_subject:
            sys.exit(f"no trust ledger for {card_id}; rerun without --keep, or pass --trust-existing after inspecting the branch")
    # opencode takes its session directory from PWD, not the process cwd; without this the
    # worker runs in the checkout the runner was started from.
    # one target per card: concurrent cards on a shared target serialize on its lock
    env = git_env(dict(os.environ, CARGO_TARGET_DIR=str(TARGET_DIR / card_id), PWD=str(wt)))
    # The container binds TARGET_DIR/<card_id> back writable, and a mask never
    # binds a directory that does not exist, so it is created here, runner-side,
    # before the first attempt (a fresh host would otherwise fail every build
    # inside the container with EROFS on its first run). refs/heads/card, the
    # one writable part of the ref store (rework R7), is created for the same
    # reason: it is missing when every card ref is packed.
    TARGET_DIR.mkdir(parents=True, exist_ok=True)
    (TARGET_DIR / card_id).mkdir(exist_ok=True)
    ensure_card_ref_dir(wt)
    # --keep resumes unfinished work, which need not be formatted yet. The
    # pre-flight runs in a container (rework R8): its checkout is the base's,
    # and a base a worker can reach is not trusted — measured with the real
    # cargo, a committed nucleus/v3/.cargo/config.toml with `[alias]
    # fmt = "test --all --"` turned `cargo fmt --all -- --check` into a test
    # run, whose build phase ran the base's build.rs in this runner's pid
    # namespace. Contained, the same alias runs inside and the refusal below
    # stops the run; a timeout is the same refusal, never an uncontained retry.
    if args.keep:
        rc, out = 0, ""
    else:
        pf = spawn_contained(["/bin/sh", "-c", "cd nucleus/v3 && cargo fmt --all -- --check"], wt, git_env(env), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        try:
            rc, out = finish_contained(pf, ACCEPT_S)
        except subprocess.TimeoutExpired:
            sys.exit(f"preflight: cargo fmt did not finish in {ACCEPT_S // 60} min (contained); fix the base before issuing a card")
        if rc:
            sys.exit("preflight: base is not rustfmt-clean; fix it before issuing a card\n" + out[-800:])

    wt_cards = wt / "nucleus/v3/cards"
    wt_cards.mkdir(parents=True, exist_ok=True)
    shutil.copy(card_path, wt_cards / card_path.name)
    shutil.copy(CARDS / "WORKER-PROMPT.local.md", wt_cards / "WORKER-PROMPT.local.md")
    for extra in ("PLAN-v3.local.md",):
        src = CARDS / extra
        if src.exists():
            shutil.copy(src, wt_cards / extra)
    (wt / "opencode.json").write_text(json.dumps(OPENCODE_CONFIG, indent=2))
    log_dir = CARDS / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)

    prompt = (CARDS / "WORKER-PROMPT.local.md").read_text()
    prompt += f"\n\nYour card is `nucleus/v3/cards/{card_path.name}`. Base branch: `{args.base}`. Begin.\n"

    # Anything on the branch before the first attempt was not written by this run's worker.
    _, pre_head = run([GIT, "rev-parse", "HEAD"], wt)
    pre_head = pre_head.strip()
    # Once per run, never per attempt: a ref an earlier (or killed) attempt moved
    # must still differ at every later check.
    try:
        refs_before = ref_snapshot(wt)
    except subprocess.CalledProcessError as e:
        why = ((e.stderr or "").strip().splitlines() or ["no stderr"])[0]
        sys.exit(f"[{card_id}] cannot snapshot refs: {' '.join(e.cmd)} failed (exit {e.returncode}): {why}")
    refs_reported, refs_final = None, False

    def refs_moved(header):
        # Prints the operator's restore commands but never runs them: a concurrent
        # legitimate update could be clobbered, and the operator decides.
        nonlocal refs_reported
        # R9: the two plants are refused before ref_violations runs, because
        # its own outside git would follow them — rev-list refs/heads/<branch>
        # reads a branch symref, and every read of HEAD follows a planted one.
        # When they fire, the ancestry reads are skipped: the run fails without
        # this runner's git ever resolving the plant. symref_problems also
        # names a branch another run's worktree add -B would have written
        # through; head_symref_problem is what fails a mid-run HEAD plant.
        sym = symref_problems(wt) + head_symref_problem(wt, branch)
        bad = sym if sym else ref_violations(wt, refs_before, branch, pre_head)
        if bad and bad != refs_reported:
            lines = [f"[{card_id}] {header}:"]
            for i, v in enumerate(bad):
                lines.append(v)
                ref, _, rest = v.partition(": ")
                if not ref.startswith("refs/") or (i + 1 < len(bad) and bad[i + 1].startswith(ref + ": ")):
                    continue  # a git failure, or not this ref's last entry
                old, new = rest.split(" ")[0], rest.split(" ")[2]
                fix = f"git update-ref -d {ref} {new}" if old == "(none)" else f"git update-ref {ref} {old} {'0' * len(old)}" if new == "(deleted)" else f"git update-ref {ref} {old} {new}"
                lines.append(f"  to restore (not run; check for a concurrent update first): {fix}")
            print("\n".join(lines), flush=True)
            refs_reported = bad
        return bad

    session = None
    # "gate": the card's last Acceptance line (GATE_CMD) is never run here; see
    # the Acceptance loop. Every result says so, so no reader takes "pass" for a gate.
    result = {"pass": False, "attempts": 0, "in": 0, "out": 0, "reasoning": 0, "scope": "n/a", "seconds": 0, "killed": [], "gate": "deferred"}
    t0 = time.time()
    failure = ""
    child = None
    run_id = uuid.uuid4().hex
    old_term = signal.signal(signal.SIGTERM, _sigterm)
    ledger_append(ledger, {"run": run_id, "start": pre_head, "t": t0})
    try:
        for attempt in range(1, args.attempts + 1):
            if free_gb(WT_ROOT) < args.min_free_gb:
                sys.exit(f"[{card_id}] only {free_gb(WT_ROOT):.1f} GB free (< {args.min_free_gb}); stopping before attempt {attempt}")
            result["attempts"] = attempt
            effort = "max" if attempt == args.attempts else args.effort
            log = log_dir / f"{card_id}.attempt{attempt}.jsonl"
            cmd = ["opencode", "run", "--standalone", "-m", f"{args.model}#{effort}", "--format", "json", "--auto", "--thinking"]
            if session:
                cmd += ["-s", session]
            msg = prompt if (attempt == 1 or not session) else f"Acceptance or scope failed. Fix it within the same card. Failure output:\n\n{failure}\n\nRe-run the acceptance commands (not the last one, the full gate: the gate session runs it), commit, then end with the RESULT block."
            cmd.append(msg)
            print(f"[{card_id}] attempt {attempt}: opencode {args.model} effort {effort}", flush=True)
            finished = False
            killed = None  # "silence" or "timeout"; a no-output restart is not a kill of the attempt
            for start in range(3):
                pump = None
                with open(log, "wb") as fh:
                    # In its own container and process group. The group does not reach
                    # opencode's children (its tool shells leave it); the container
                    # does. See CONTAIN and kill_child. Its stdout comes through the
                    # _relay thread: cards/logs is read-only inside the container, so
                    # the runner writes the attempt log through its own descriptor.
                    child = spawn_contained(cmd, wt, env, keep_runtime=bus, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
                    pump = threading.Thread(target=_relay, args=(child, fh), daemon=True)
                    pump.start()
                    t_start = time.time()
                    while child.poll() is None:
                        time.sleep(POLL_S)
                        waited = time.time() - t_start
                        st = log.stat()
                        silence = int(time.time() - st.st_mtime) if st.st_size else int(waited)
                        if waited > NO_OUTPUT_S and st.st_size == 0:
                            end_container(child)
                            result["killed"].append({"attempt": attempt, "reason": "no-output", "silence_s": silence})
                            print(f"[{card_id}] attempt {attempt}: no output at all after {waited / 60:.0f} min (provider stall?); restarting opencode (start {start + 1})", flush=True)
                            break
                        if st.st_size and silence > STALL_S:
                            end_container(child)
                            killed = "silence"
                            failure = f"opencode run killed: no output for {STALL_S // 60} minutes (stalled model call); continue the card"
                            break
                        if waited > ATTEMPT_S or free_gb(WT_ROOT) < args.min_free_gb / 2:
                            end_container(child)
                            killed = "timeout"
                            failure = f"opencode run killed: timed out after {ATTEMPT_S // 60} minutes or disk nearly full"
                            break
                    else:
                        # opencode exited by itself, and its namespace died with it.
                        # kill_child closes this attempt the same way as a kill
                        # before anything reads the branch: its children are gone,
                        # whatever session or group they moved to.
                        end_container(child)
                        finished = True
                    # The relay's flushes precede its EOF, so once the container is
                    # dead and this join returns, the log file holds every byte.
                    # Joined inside the `with` (rework R5): the join must happen
                    # while the file is still open, or a relay holding bytes writes
                    # them into a closed file (ValueError, swallowed, lost). No
                    # deadlock: the join is bounded, and a relay that died on ENOSPC
                    # leaves the stall or disk kill to end the run.
                    if pump is not None:
                        pump.join(30)
                if finished or killed:
                    break
            if '"provider.quota"' in log.read_text(errors="replace"):
                sys.exit(f"[{card_id}] provider usage limit reached; stopping (rerun with --keep after the reset)")
            # A killed attempt's partial log counts too: hours of real output must not read as a 0-token stall.
            toks, sess = parse_tokens(log)
            session = sess or session
            for k, key in (("in", "input"), ("out", "output"), ("reasoning", "reasoning")):
                result[k] += toks[key]
            if killed:
                result["killed"].append({"attempt": attempt, "reason": killed, "silence_s": silence})
                why = "of silence" if killed == "silence" else "(timed out or disk nearly full)"
                print(f"[{card_id}] attempt {attempt}: opencode killed after {(silence if killed == 'silence' else waited) / 60:.0f} min {why} ({silence} s since its last output; {toks['input']}/{toks['output']} tokens this attempt)", flush=True)
            # Every attempt, killed ones too: the worker cannot repair a ref outside
            # its worktree, and a retry prompt would invite it to try.
            if refs_moved("refs changed outside the card branch; stopping"):
                result["scope"] = "OUTSIDE"
                break
            if not finished:
                continue
            stray = stray_commits(card_id, branch, t0)
            if stray:
                result["scope"] = "OUTSIDE"
                # The failure entry names the trusted-path git it ran, so the
                # selector reads the entry's fixed suffix, not the command's
                # first word.
                what = "cannot list commits to check for stray ones" if stray[0].endswith("(cannot list commits; treating as stray)") else "worker committed outside its worktree"
                print(f"[{card_id}] {what}; stopping:\n" + "\n".join(stray), flush=True)
                break
            bad = scope_violations(wt, args.base, touch, card_id, pre_head, ledger)
            if bad:
                result["scope"] = "FAIL"
                failure = "Scope violations (revert them):\n" + "\n".join(bad)
                print(failure, flush=True)
                continue
            result["scope"] = "ok"
            failures = []
            for c in accept:
                # ENF-FASTGATE-1 (the owner's 2026-11-27 yes): the full gate is
                # not run after an attempt. The gate session's fresh-gate.sh run,
                # in an isolated checkout of the commit, is the card's full gate,
                # and promote-pass.sh runs another before any merge reaches the
                # scaffold, so no card merges with less testing; a fmt or clippy
                # slip the gate finds is a REWORK. validate_card still requires
                # the line, last, so every card keeps naming its gate. Only that
                # exact line is deferred, and every other line still decides pass.
                if c.strip() == GATE_CMD:
                    print(f"[{card_id}] DEFERRED: {c} (the gate session runs it in fresh-gate.sh)", flush=True)
                    continue
                # One container per command, ended before the next one starts, so
                # nothing a line starts is alive for the next line or the end record.
                # In `child`, so a signal during the wait still reaches the finally.
                # keep_runtime carries the card's podman opt-in (Work 5).
                child = spawn_contained(["/bin/sh", "-c", c], wt, git_env(env), keep_runtime=bus, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
                rc, out = finish_contained(child, ACCEPT_S)
                # A line that passed while its `cargo test` ran no test fails here (no_tests_ran).
                note = no_tests_ran(c, rc, out)
                if note:
                    rc, out = 1, out + "\n" + note
                print(f"[{card_id}] {'PASS' if rc == 0 else 'FAIL'}: {c}", flush=True)
                if rc:
                    failures.append(failure_text(c, out))
            try:
                dirty = "\n".join(f"{xy} {f}" for xy, f in worktree_changes(wt) if f != "opencode.json")
            except subprocess.CalledProcessError as e:
                why = ((e.stderr or "").strip().splitlines() or ["no stderr"])[0]
                dirty = f"{' '.join(e.cmd)} failed (exit {e.returncode}): {why} (cannot list uncommitted changes)"
            if dirty.strip():
                failures.append("Uncommitted changes (commit the card's work):\n" + dirty.strip())
                print(f"[{card_id}] FAIL: uncommitted changes", flush=True)
                print(failures[-1], flush=True)
            if not failures:
                result["pass"] = True
                break
            failure = "\n\n".join(failures)
        result["seconds"] = int(time.time() - t0)

        # The row reports the final tree, however the loop ended: a killed or
        # exhausted last attempt used to leave "scope n/a". R9: the plants are
        # refused first, because the scope diff below reads HEAD (git diff
        # base...HEAD), so it runs behind the check, never through a plant
        # that would bend its report; the row's scope value is unchanged.
        refs_bad, refs_final = refs_moved("final ref check: refs changed outside the card branch"), True
        bad = scope_violations(wt, args.base, touch, card_id, pre_head, ledger)
        result["scope"] = "OUTSIDE" if refs_bad or stray_commits(card_id, branch, t0) else "FAIL" if bad else "ok"
        if bad:
            print(f"[{card_id}] final scope FAIL: " + "; ".join(bad), flush=True)
        row = f"| {time.strftime('%Y-%m-%d %H:%M')} | {card_id} | {args.model.split('/')[-1]} | {result['attempts']} | {'yes' if result['pass'] else 'NO'} | {result['scope']} | {result['in']} | {result['out'] + result['reasoning']} | {result['seconds']}s |\n"
        runlog = CARDS / "RUNLOG.local.md"
        if not runlog.exists():
            runlog.write_text("| when | card | model | attempts | pass | scope | in tok | out tok | time |\n|---|---|---|---|---|---|---|---|---|\n")
        with open(runlog, "a") as fh:
            fh.write(row)
        print(json.dumps(result))
        print(f"worktree: {wt} (branch {branch}); review with: git -C {wt} diff {args.base}...HEAD --stat")
    finally:
        # Every exit (finish, exhausted, quota, disk, stray, exception, SIGINT,
        # SIGTERM) closes this run's range. The child dies first: one that
        # outlives the runner keeps committing after the end record.
        old_int = signal.signal(signal.SIGINT, signal.SIG_IGN)
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        # Whether or not opencode itself is alive: this attempt's end may have been
        # interrupted. kill_child skips killpg if it already killed this child's group.
        # child is the latest container: each earlier one was ended before it started.
        if child is not None:
            end_container(child)
        # R9: the end record reads HEAD, and an outside read of a planted HEAD
        # follows the plant — it resolves to another branch's tip, which would
        # close this run's range at a commit that is not the branch's. Refused,
        # the range stays open: worker_commits then counts every commit in
        # base..HEAD as this run's worker's, which fails closed.
        head = ""
        if head_symref_problem(wt, branch):
            print(f"[{card_id}] the worktree's HEAD is not {branch}; leaving the ledger range open (verdict X-6-F1-F1-F2-F1-F2 R9)", flush=True)
        else:
            _, head = run([GIT, "rev-parse", "HEAD"], wt)
            head = head.strip()
        ledger_append(ledger, {"run": run_id, "end": head if OID_RE.fullmatch(head) else None, "t": time.time()})
        if not refs_final:  # an exit that skipped the final check (quota, disk, exception, signal)
            refs_moved("refs changed outside the card branch (at exit)")
        signal.signal(signal.SIGINT, old_int)
        signal.signal(signal.SIGTERM, old_term)
    sys.exit(0 if result["pass"] else 1)


if __name__ == "__main__":
    main()
