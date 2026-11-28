#!/usr/bin/env bash
# Provenance (card A-1a): nucleus/v2/scripts/check-api-surface.sh at 187cb226a9bf57ab2a7ba6b2b90fb28cdaf27c6b.
# Card A-1a-B-F2 hardened it after verdicts/A-1a-B.md (its bypass table).
# Standard-tier code may use only the allowlisted public API of the core crates
# nucleus-store, nucleus-env, nucleus-am and nucleus-txn (PLAN-v3 §6.1). Allowlist: api-allowlist.txt.
#
#   check-api-surface.sh   the lint, on this workspace (nucleus/v3)
#
# Scope: every .rs file under crates/ except the core crates below and the
# paths in CORE_PATHS. New crates are in scope by default.
#
# Besides a path that is not in the allowlist (the rules in
# xtask/src/api_surface.rs), the lint refuses:
# - a renamed dependency on a core crate, because the lint matches crate names.
#   The grep below reads the manifests as text (so it also sees the root
#   manifest's [workspace.dependencies], which cargo lists only where a crate
#   uses it); the rules in xtask/src/api_deps.rs read what cargo decoded
#   (`cargo metadata`), so no quoting can hide a rename from them;
# - a path dependency that leaves crates/, and a target compiled from outside
#   its own crate directory: standard-tier code could be routed through a crate
#   that re-exports a core crate whole (spikes/, bench/, or one outside the
#   workspace);
# - a symbolic link under a non-core crate: the lint reads files by path, and
#   a link can leave the crate or bring in another crate's source.
#
# Exit: 0 clean, 1 a rule is broken, 2 an input cannot be read.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
# shellcheck source=core-paths-lib.sh
. "$here/core-paths-lib.sh"
real=$(cd "$here/.." && pwd)

# A core crate is exempt by its directory name here. Other premium code (the
# catalog and embedded crates once card B-00 moves them in) is exempt through
# CORE_PATHS only, so the S-editable rest of those crates is still linted.
core_crates="nucleus-store nucleus-env nucleus-am nucleus-txn"

# xtask CMD...: the lint's parser, built from this workspace, by the command
# the step always ran. (A caller in another directory names the workspace.)
xtask() {
  if [ "$PWD" = "$real" ]; then
    cargo run -q -p xtask -- "$@"
  else
    cargo run -q --manifest-path "$real/Cargo.toml" -p xtask -- "$@"
  fi
}

# lint ROOT: the lint on the workspace at ROOT. Prints each refusal as it is
# found; returns non-zero if a rule is broken or an input cannot be read. The
# body runs in a subshell (it changes directory, and it ends with `exit`), and
# it handles every failure itself: the self-test calls this inside a `$(…)`,
# and nothing may depend on `set -e` reaching it.
lint() (
  lint_body "$1"
)

lint_body() {
  local root=$1 dir crate f rc entries kind t
  local dirs=() manifests=(Cargo.toml) core_src=() files=() links=()
  local tmp args
  cd "$root" || { echo "api-surface: cannot enter $root" >&2; exit 2; }
  tmp=$(mktemp -d) || { echo "api-surface: cannot create a temporary directory" >&2; exit 2; }
  trap 'rm -rf "$tmp"' EXIT
  for f in Cargo.toml CORE_PATHS api-allowlist.txt; do
    [ -f "$f" ] || { echo "api-surface: $root/$f is missing" >&2; exit 2; }
  done
  entries=$(core_entries <CORE_PATHS) || { echo "api-surface: cannot read $root/CORE_PATHS" >&2; exit 2; }
  for dir in crates/*/; do
    dir=${dir%/}
    [ -d "$dir" ] || continue # nothing under crates/: the glob stays as written
    crate=${dir##*/}
    case " $core_crates " in *" $crate "*) continue ;; esac
    dirs+=("$dir")
    manifests+=("$dir/Cargo.toml")
  done
  # A symbolic link under a non-core crate, or a crate directory that is one,
  # is refused before anything is read. Followed, a link could leave the crate
  # for spikes/ or for a core crate's sources; skipped, its file would not be
  # read at all (find -type f passes a link by).
  if [ ${#dirs[@]} -gt 0 ]; then
    : >"$tmp/links"
    for dir in "${dirs[@]}"; do
      find "$dir" -type l -print0 >>"$tmp/links" || { echo "api-surface: cannot list $dir" >&2; exit 2; }
    done
    while IFS= read -r -d '' f; do
      t=$(readlink "$f")
      kind="a symbolic link under a non-core crate"
      for dir in "${dirs[@]}"; do [ "$dir" != "$f" ] || kind="a symbolic link for a crate directory"; done
      links+=("$kind: $f -> $t")
    done <"$tmp/links"
    if [ ${#links[@]} -gt 0 ]; then
      for f in "${links[@]}"; do echo "api-surface: $f" >&2; done
      exit 1
    fi
  fi
  for f in "${manifests[@]}"; do
    [ -f "$f" ] || {
      echo "api-surface: $f is missing (a directory under crates/ that is not a core crate is a standard-tier crate and has a manifest)" >&2
      exit 1
    }
  done
  if grep -nE 'package[[:space:]]*=[[:space:]]*"nucleus-(store|env|am|txn)"' "${manifests[@]}"; then
    echo "api-surface: renamed core-crate dependencies are not allowed" >&2
    exit 1
  fi
  : >"$tmp/all"
  if [ ${#dirs[@]} -gt 0 ]; then
    for dir in "${dirs[@]}"; do
      find "$dir" -name '*.rs' -type f >>"$tmp/all" || { echo "api-surface: cannot list $dir" >&2; exit 2; }
    done
  fi
  while IFS= read -r f; do
    is_core "$f" "$entries" >/dev/null || files+=("$f")
  done < <(LC_ALL=C sort "$tmp/all")
  # No standard-tier crate directory: there is no file to read and no manifest
  # to judge, and cargo is not run (the scaffold today).
  if [ ${#dirs[@]} -eq 0 ]; then
    echo "api-surface: no files in scope"
    exit 0
  fi
  # What cargo decoded from the manifests (xtask/src/api_deps.rs). Offline, and
  # it resolves nothing: it writes no lock file and needs no network.
  cargo metadata --no-deps --format-version 1 --offline --manifest-path Cargo.toml >"$tmp/metadata.json" || {
    rc=$?
    echo "api-surface: cargo metadata failed on $root (exit $rc)" >&2
    exit 1
  }
  # The core crates' own sources: the associated items of a listed type
  # (xtask/src/api_surface.rs, `inherent_items`).
  for crate in $core_crates; do
    [ -d "crates/$crate/src" ] || continue
    find "crates/$crate/src" -name '*.rs' -type f >"$tmp/core" || { echo "api-surface: cannot list crates/$crate/src" >&2; exit 2; }
    while IFS= read -r f; do core_src+=(--core "$f"); done < <(LC_ALL=C sort "$tmp/core")
  done
  args=(--core-crates "${core_crates// /,}" --metadata "$tmp/metadata.json")
  xtask api-surface ${args[@]+"${args[@]}"} ${core_src[@]+"${core_src[@]}"} -- api-allowlist.txt ${files[@]+"${files[@]}"}
}

case "${1:-}" in
  '') lint "$real" ;;
  *) echo "usage: check-api-surface.sh" >&2; exit 2 ;;
esac
