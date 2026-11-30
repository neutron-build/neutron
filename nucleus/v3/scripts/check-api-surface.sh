#!/usr/bin/env bash
# Provenance (card A-1a): nucleus/v2/scripts/check-api-surface.sh at 187cb226a9bf57ab2a7ba6b2b90fb28cdaf27c6b.
# Card A-1a-B-F2 hardened it after verdicts/A-1a-B.md (its bypass table) and
# added --self-test. Its REWORK (verdicts/A-1a-B-F2.md) closed the routes that
# verdict found: a directive under another name, a listed type under a name the
# lint did not follow, the method form's scope, a proc-macro crate, a build
# script, and this self-test's shell-error check; and, while closing those, a
# directive assembled from a macro's variables, a listed type's name or
# `Self` handed to a macro, and an item's name passed to a macro that steps
# into it. A second REWORK closed three routes a confirming gate found: a
# listed type reached through a type-level identity (`<Id<BTree>>::CAP`), a
# macro of the crate renamed by `use`, and a step whose `.` is handed to a
# macro as a variable (`join!($x, ., $m)`). A third REWORK inverted the rule
# on a type reached under a name the lint cannot see: a withheld name after
# `::` is refused unless the path's head is proved to be something else, and
# the heads are allowlisted; and it closed a withheld name at any place in a
# crate macro's invocation, and a withheld literal next to a macro variable
# in a rule.
# Standard-tier code may use only the allowlisted public API of the core crates
# nucleus-store, nucleus-env, nucleus-am and nucleus-txn (PLAN-v3 §6.1). Allowlist: api-allowlist.txt.
#
#   check-api-surface.sh              the lint, on this workspace (nucleus/v3)
#   check-api-surface.sh --self-test  the lint's own test, on fixtures in a temp dir
#
# Scope: every .rs file under crates/ except the core crates below and the
# paths in CORE_PATHS. New crates are in scope by default.
#
# What the lint refuses. The path rules are in xtask/src/api_surface.rs, the
# manifest rules in xtask/src/api_deps.rs, the rest here:
# - a path that is not in the allowlist, and an aliased crate root (it would
#   hide later paths);
# - a core crate name that is neither a path root nor a plain
#   `use nucleus_store;` / `extern crate nucleus_store;` item (it could only be
#   handed to a macro, which builds the path out of sight), and a path that
#   continues into a macro variable (it reads as a glob);
# - an `include!` or `#[path = …]` whose target is not a plain string literal
#   naming an existing `.rs` file inside the crate's own directory: the lint
#   reads a crate's `.rs` files by path, so it would not read such a target.
#   A directive the lint would not see is refused first: the identifier
#   `include` anywhere it is not the `include!(…)` directive itself (imported
#   under another name, or passed to a macro), and a macro rule that builds a
#   macro call (`$x!(…)`) or an attribute (`#[$x = …]`) from a macro variable;
# - an associated fn or const of an allowlisted type that has no entry of its
#   own, in any path to it, as `Self` inside an `impl` for the type, and as a
#   method call after a dot, in all standard-tier code. A type is
#   allowlisted through an entry that names it and through a module or
#   crate-root entry above it (the allowlist's header says more). Its name is
#   not handed to a macro as an argument (a macro can step from it into an
#   item), a `Self` written in a macro's rules is followed to where an
#   `impl` for the type invokes the macro, and an item's name is not passed
#   to a macro that steps into it (`BTree::$f`). A withheld name is not given
#   to a macro of the crate at all, wherever it stands in the invocation
#   (`$x.$m()`, `join!($x, ., $m)`, `x::root_page`; one token alone is not a
#   name given, a metavariable's own name inside a rule whose matcher binds
#   it, so `call!(t, root_page!)`, `call!(t, root_page!())` and
#   `call!(t, $ root_page)` are refused); a withheld literal of a rule is
#   refused next to a macro variable (`BTree $a CAP`, called `m!(::)`). A withheld name after `::` is refused unless the head of its
#   path is proved to be something other than a listed type: a type or a
#   module the crate declares, `crate`/`self`/`super`, a name of the prelude,
#   `std`/`core`/`alloc`, a dependency, and each segment between; a type
#   alias, a generic parameter, an associated type, a projection and a
#   bracket are never proved (`T::Item::CAP`, `Id::<BTree>::CAP`,
#   `<Id<BTree>>::CAP`, `<BTree as Same>::Me::open`), and a generic
#   parameter's name is never proved wherever the crate writes it (`fn
#   g<std: …>` binds `std`, and `std::Item::CAP` is refused). Nor is a name proved in
#   a crate that binds a name to a type through a macro variable (`type $x`,
#   `use … as $x` in a rule): a name bound that way can be a prelude name's
#   or a crate root's. A turbofish on a proven head is free
#   (`Vec::<u32>::new()`). `Self` is judged by the same heads
#   (`impl Ext for Id<BTree>` may be the listed type; `impl Trait` in a
#   method's signature is no impl block); and a macro of the crate is not
#   renamed by `use`;
# - a renamed dependency on a core crate, because the lint matches crate names.
#   The grep below reads the manifests as text (so it also sees the root
#   manifest's [workspace.dependencies], which cargo lists only where a crate
#   uses it); the rules in xtask/src/api_deps.rs read what cargo decoded
#   (`cargo metadata`), so no quoting can hide a rename from them;
# - a path dependency that leaves crates/, a target compiled from outside
#   its own crate directory, and a proc-macro crate or a build script:
#   standard-tier code could be routed through a crate that re-exports a core
#   crate whole (spikes/, bench/, or one outside the workspace), or through
#   code the lint does not read (what a macro expands to, what a build script
#   writes);
# - a symbolic link under a non-core crate: the lint reads files by path, and
#   a link can leave the crate or bring in another crate's source.
#
# Exit: 0 clean; non-zero otherwise (1 a rule is broken, or cargo could not
# read the workspace's manifests; 2 a file or a document could not be read).
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
# shellcheck source=core-paths-lib.sh
. "$here/core-paths-lib.sh"
real=$(cd "$here/.." && pwd)

# A core crate is exempt by its directory name here. Other premium code (the
# catalog and embedded crates once card B-00 moves them in) is exempt through
# CORE_PATHS only, so the S-editable rest of those crates is still linted.
core_crates="nucleus-store nucleus-env nucleus-am nucleus-txn"

# xtask CMD...: the lint's parser, built from this workspace. In this
# workspace it is the command the step always ran; the self-test runs the lint
# on a fixture, so there the workspace is named.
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
  local args
  cd "$root" || { echo "api-surface: cannot enter $root" >&2; exit 2; }
  # tmp is not local: the EXIT trap runs after this function has returned
  # (when xtask's status is the body's), and a local would be gone by then.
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

# --- self-test ---------------------------------------------------------------
# The lint's own test (card A-1a-B-F2): a throwaway workspace per case, and
# the real `lint` through the real xtask. It needs cargo (it builds xtask, and
# reads each fixture's manifests as the lint does) and no network. It prints
# one line per case, `ok   api-surface self-test: NAME` or `FAIL …` with the
# lint's output indented under it, then `api-surface: self-test: N case(s), M
# failed`, and exits 1 if M is not 0.

# fx: a fresh fixture workspace in $st_case: a root manifest, a CORE_PATHS, an
# empty allowlist and fake core crates shaped like the real ones (nucleus-am
# has no CORE_PATHS line, as the real one until B-00).
fx() {
  local c
  rm -rf "$st_case"
  mkdir -p "$st_case/crates"
  # Members: the crates under crates/. A crate under spikes/ or bench/ is a
  # path dependency of a case's crate, never a member the rules read.
  printf '[workspace]\nresolver = "3"\nmembers = ["crates/*"]\n' >"$st_case/Cargo.toml"
  printf 'crates/nucleus-store/\ncrates/nucleus-env/\napi-allowlist.txt\n' >"$st_case/CORE_PATHS"
  : >"$st_case/api-allowlist.txt"
  for c in nucleus-store nucleus-env nucleus-am; do
    mkdir -p "$st_case/crates/$c/src"
    printf '[package]\nname = "%s"\nversion = "0.1.0"\nedition = "2024"\n' "$c" >"$st_case/crates/$c/Cargo.toml"
    printf 'pub fn f() -> u8 { 1 }\n' >"$st_case/crates/$c/src/lib.rs"
  done
  cat >"$st_case/crates/nucleus-env/src/lib.rs" <<'R'
pub trait Env {
    fn read(&self) -> u8;
}
R
  cat >"$st_case/crates/nucleus-store/src/lib.rs" <<'R'
pub mod page {
    pub const SLOT: usize = 4;
}
pub mod tree;
pub use tree::BTree;
R
  cat >"$st_case/crates/nucleus-store/src/tree.rs" <<'R'
pub struct BTree {
    root: u64,
}
impl BTree {
    pub fn new() -> Self {
        Self { root: 0 }
    }
    pub fn open(root: u64) -> Self {
        Self { root }
    }
    pub const CAP: usize = 16;
    pub async fn load() -> u64 {
        0
    }
    pub(crate) fn hidden() {}
    fn private() {}
    pub fn root_page(&self) -> u64 {
        fn nested() -> u64 {
            9
        }
        self.root + nested()
    }
}
impl core::fmt::Debug for BTree {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        Ok(())
    }
}
R
}

# std LIB_RS [MANIFEST-LINE...]: the standard-tier crate crates/zz-std, which
# depends on nucleus-store and nucleus-env by path, with LIB_RS as its source
# and the MANIFEST-LINEs appended to its manifest.
std() {
  local line
  mkdir -p "$st_case/crates/zz-std/src"
  cat >"$st_case/crates/zz-std/Cargo.toml" <<'T'
[package]
name = "zz-std"
version = "0.1.0"
edition = "2024"

[dependencies]
nucleus-store = { path = "../nucleus-store" }
nucleus-env = { path = "../nucleus-env" }
T
  for line in "${@:2}"; do printf '%s\n' "$line" >>"$st_case/crates/zz-std/Cargo.toml"; done
  printf '%s\n' "$1" >"$st_case/crates/zz-std/src/lib.rs"
}

# file NAME CONTENT: one more file of the standard-tier crate, under its src/.
file() { mkdir -p "$st_case/crates/zz-std/src/$(dirname "$1")"; printf '%s\n' "$2" >"$st_case/crates/zz-std/src/$1"; }

# crate_file NAME CONTENT: one more file of the standard-tier crate, anywhere
# under it (examples/, tests/), as the script lists them.
crate_file() { mkdir -p "$st_case/crates/zz-std/$(dirname "$1")"; printf '%s\n' "$2" >"$st_case/crates/zz-std/$1"; }

# allow ENTRY...: entries for the fixture's allowlist.
allow() { printf '%s\n' "$@" >>"$st_case/api-allowlist.txt"; }

# shim DIR NAME PATH-TO-NUCLEUS-STORE: a crate at DIR (relative to the
# fixture, or absolute) named NAME that re-exports nucleus-store whole.
shim() {
  local d=$1
  case $d in /*) ;; *) d=$st_case/$d ;; esac
  mkdir -p "$d/src"
  printf '[package]\nname = "%s"\nversion = "0.1.0"\nedition = "2024"\n\n[dependencies]\nnucleus-store = { path = "%s" }\n' "$2" "$3" >"$d/Cargo.toml"
  printf 'pub use nucleus_store::*;\n' >"$d/src/lib.rs"
}

# sibling NAME LIB_RS: one more standard-tier crate, crates/NAME, which depends
# on the core crates by path. Its files are read with the first crate's; the
# standard crate may depend on it (a MANIFEST-LINE of std).
sibling() {
  local d=$st_case/crates/$1
  mkdir -p "$d/src"
  printf '[package]\nname = "%s"\nversion = "0.1.0"\nedition = "2024"\n\n[dependencies]\nnucleus-store = { path = "../nucleus-store" }\nnucleus-env = { path = "../nucleus-env" }\n' "$1" >"$d/Cargo.toml"
  printf '%s\n' "$2" >"$d/src/lib.rs"
}

# proc_macro_crate: a proc-macro crate under crates/ (zz-pm), depending on
# nothing: `proc_macro` ships with the toolchain. Its one macro returns a core
# path as Rust text, which the lint does not read.
proc_macro_crate() {
  mkdir -p "$st_case/crates/zz-pm/src"
  printf '[package]\nname = "zz-pm"\nversion = "0.1.0"\nedition = "2024"\n\n[lib]\nproc-macro = true\n' >"$st_case/crates/zz-pm/Cargo.toml"
  cat >"$st_case/crates/zz-pm/src/lib.rs" <<'R'
use proc_macro::TokenStream;
#[proc_macro]
pub fn go(_: TokenStream) -> TokenStream {
    "::nucleus_store::BTree::open(7).root_page()".parse().unwrap_or_default()
}
R
}

# run_case: the real lint on the fixture; its output in st_out, its status in
# st_rc. The lint's temporary directories go to a directory of the self-test,
# which must be empty again once the lint has returned. A shell error of the
# script itself (set -u: "unbound variable") fails the case whatever it
# expected: `case` matches the pattern; `[ … != *pattern* ]` does not.
run_case() {
  st_rc=0
  st_left=
  st_out=$(TMPDIR="$st_t/lint-tmp" lint "$st_case" 2>&1) || st_rc=$?
  [ -z "$(ls -A "$st_t/lint-tmp")" ] || st_left="left a temporary directory behind: $(ls -A "$st_t/lint-tmp" | tr '\n' ' ')"
  case $st_out in *"unbound variable"*) st_left="${st_left:+$st_left; }a shell error in the script itself" ;; esac
}

# broken NAME WHY: a failure of the script itself, whatever the case expected.
broken() { bad "$1" "$2"; return 0; }

# ok NAME / bad NAME WHY: one case's result.
ok() { echo "ok   api-surface self-test: $1"; }
bad() {
  echo "FAIL api-surface self-test: $1 ($2)"
  sed 's/^/     /' <<<"$st_out"
  st_fails=$((st_fails + 1))
}

# refused NAME PATTERN [AFTER]: the lint refuses the fixture and its output
# holds PATTERN; with AFTER, it does not hold AFTER: the lint stopped at the
# first rule, before it reached the one that would name AFTER.
refused() {
  st_cases=$((st_cases + 1))
  run_case
  [ -z "$st_left" ] || { broken "$1" "$st_left"; return 0; }
  if [ "$st_rc" -eq 0 ]; then
    bad "$1" "exit 0; wanted a refusal naming: $2"
  elif ! grep -qF -- "$2" <<<"$st_out"; then
    bad "$1" "exit $st_rc, but nothing names: $2"
  elif [ $# -ge 3 ] && grep -qF -- "$3" <<<"$st_out"; then
    bad "$1" "the refusal names $2, but the lint went on to name: $3"
  else
    ok "$1"
  fi
}

# clean NAME: the lint passes the fixture.
clean() {
  st_cases=$((st_cases + 1))
  run_case
  if [ -n "$st_left" ]; then broken "$1" "$st_left"; elif [ "$st_rc" -eq 0 ]; then ok "$1"; else bad "$1" "exit $st_rc; wanted exit 0"; fi
}

self_test() {
  local st_cases=0 st_fails=0 name
  local via='macro_rules! via { ($c:ident) => { $c::page::SLOT } }'
  # st_t is global on purpose: the EXIT trap removes it after this function returns.
  st_t=$(mktemp -d) || { echo "api-surface: self-test: cannot create a temporary directory" >&2; exit 1; }
  trap 'rm -rf "$st_t"' EXIT
  st_case=$st_t/case
  local out=$st_t/outside
  mkdir -p "$out" "$st_t/lint-tmp"

  # The rules the lint had before this card, kept.
  fx
  std 'pub fn k() -> usize { nucleus_store::page::SLOT }'
  allow nucleus_store::page::SLOT
  clean CLEAN-LISTED
  fx
  std 'pub fn k() -> usize { nucleus_store::page::SLOT }'
  refused REFUSE-UNLISTED '`nucleus_store::page::SLOT` is not in the API allowlist'
  fx
  std 'use nucleus_store as s;'
  refused REFUSE-ALIAS 'aliasing `nucleus_store` is not allowed'
  fx
  std 'use nucleus_store;
use ::nucleus_store;
extern crate nucleus_store;
pub use nucleus_store;
#[cfg(unix)]
use nucleus_env;'
  clean ALLOW-BARE-IMPORT
  fx
  std '// use nucleus_store as s; include!("x.txt"); #[path = "y"] mod m;
/* nucleus_store::page::SLOT */
pub const S: &str = "nucleus_store::page::SLOT include!(\"x\")";
pub fn f(path: &mut &str) { *path = "x.rs"; }
pub fn g(x: &dyn nucleus_env::Env) -> u8 { x.read() }
pub fn h(e: &Error) -> bool { matches!(e, Error::Io { path, .. } if path == "page") }'
  allow nucleus_env::Env
  clean COMMENTS-AND-STRINGS
  fx
  std '#[cfg(any())]
use nucleus_store::{
    page::SLOT
};
pub fn f() -> usize { nucleus_store::page::
    SLOT }'
  refused SPLIT-AND-CFG '`nucleus_store::page::SLOT` is not in the API allowlist'
  fx
  st_cases=$((st_cases + 1))
  run_case
  if [ -n "$st_left" ]; then broken NO-STANDARD-CRATES "$st_left"; elif [ "$st_rc" -eq 0 ] && [ "$st_out" = "api-surface: no files in scope" ]; then ok NO-STANDARD-CRATES; else bad NO-STANDARD-CRATES "wanted exit 0 and exactly: api-surface: no files in scope"; fi
  fx
  printf 'crates/zz-std/src/premium.rs\n' >>"$st_case/CORE_PATHS"
  std 'pub fn k() -> usize { 0 }'
  printf 'pub fn k() -> usize { nucleus_store::page::SLOT }\n' >"$st_case/crates/zz-std/src/premium.rs"
  clean G3-CORE-PATHS-EXEMPT
  std 'pub fn k() -> usize { nucleus_store::page::SLOT }'
  refused G3-CORE-PATHS-NEIGHBOUR 'crates/zz-std/src/lib.rs:1: `nucleus_store::page::SLOT` is not in the API allowlist'
  fx
  printf 'pub fn k() -> usize { nucleus_store::page::SLOT }\n' >"$st_case/crates/nucleus-am/src/lib.rs"
  clean C11-CORE-DIR-EXEMPT
  fx
  std 'pub fn a() -> usize { nucleus_store::page::SLOT }
pub fn b(e: &dyn nucleus_env::Env) -> u8 { e.read() }
pub fn c() -> u8 { nucleus_am::Heap::new() }
pub fn d() -> u64 { nucleus_txn::Ts::ZERO }'
  st_cases=$((st_cases + 1))
  run_case
  name=C10-ALL-CORE-CRATES
  if [ -n "$st_left" ]; then broken "$name" "$st_left"
  elif [ "$st_rc" -ne 0 ] && grep -qF 'lib.rs:1: `nucleus_store::' <<<"$st_out" && grep -qF 'lib.rs:2: `nucleus_env::' <<<"$st_out" &&
    grep -qF 'lib.rs:3: `nucleus_am::' <<<"$st_out" && grep -qF 'lib.rs:4: `nucleus_txn::' <<<"$st_out"; then ok "$name"; else bad "$name" "wanted one violation per core crate, on lines 1 to 4"; fi

  # B1: the crate name reached through a local macro.
  fx
  std "$via"'
pub fn k() -> usize { via!(nucleus_store) }'

  refused B1-MACRO-IDENT 'is used as a bare identifier'
  fx
  std 'macro_rules! via2 { (use $c:ident) => { $c::page::SLOT } }
pub fn k() -> usize { via2!(use nucleus_store) }'
  refused B1-USE-AS-MACRO-ARG 'is used as a bare identifier'
  fx
  std "$via"'
macro_rules! trap { (use $x:ident) => { $x } }
pub fn b() -> usize { let q = 1; let _ = trap!(use q); via!(nucleus_store) }'
  refused B1-USE-IN-MATCHER 'is used as a bare identifier'
  fx
  std "$via"'
pub fn d() -> usize { let r#use = via!(nucleus_store); r#use }'

  refused B1-RAW-USE 'is used as a bare identifier'
  fx
  std 'macro_rules! m { ($x:ident) => { use nucleus_store::$x; } }
pub fn c() -> usize { m!(page); page::SLOT }'
  refused B1-MACRO-SEGMENT '`nucleus_store::*` is not in the API allowlist'
  fx
  std 'use nucleus_store as r#as;
pub fn f() -> usize { r#as::page::SLOT }'
  refused B1-RAW-AS 'aliasing `nucleus_store` is not allowed'

  # A raw segment below a core root is the segment: reported without `r#`,
  # and listed when its plain name is.
  fx
  std 'use nucleus_store::r#page::r#SLOT;
pub fn k() -> usize { nucleus_store::r#page::SLOT }'
  refused B1-RAW-SEGMENT '`nucleus_store::page::SLOT` is not in the API allowlist'
  std 'pub fn k() -> usize { nucleus_store::r#page::r#SLOT }'
  allow nucleus_store::page::SLOT
  clean B1-RAW-SEGMENT-LISTED

  # B2: include! and #[path]. The lint reads a crate's .rs files by path, so a
  # target is allowed only when it is a plain string literal naming an
  # existing regular .rs file inside the crate's own directory.
  fx
  std 'include!("inc.txt");'
  printf 'pub fn k() -> usize { nucleus_store::page::SLOT }\n' >"$st_case/crates/zz-std/src/inc.txt"
  refused B2-INCLUDE '`include!` of `inc.txt` is not allowed in standard-tier code: the lint reads a crate'"'"'s `.rs` files by path, and this target is not a `.rs` file'
  fx
  std 'macro_rules! m { ($f:literal) => { include!($f); } }'
  refused B2-INCLUDE-IN-MACRO '`include!` whose target is not a plain string literal is not allowed in standard-tier code'
  fx
  std 'include!(concat!("part", ".rs"));'
  refused B2-INCLUDE-CONCAT '`include!` whose target is not a plain string literal is not allowed in standard-tier code'
  # The directive under another name. `include` outside the directive itself:
  # imported under another name, or handed to a macro as an argument.
  fx
  std 'use std::include as inc;
pub fn k() -> u64 { inc!("inc.txt") }'
  printf 'pub fn k() -> u64 { nucleus_store::BTree::open(7).root_page() }\n' >"$st_case/crates/zz-std/src/inc.txt"
  refused B2-INCLUDE-RENAMED '`include` is used as a bare identifier: it may only be the `include!(…)` directive itself'
  fx
  std 'macro_rules! m { ($i:ident) => { $i!("inc.txt") } }
pub fn k() -> u64 { m!(include) }'
  printf 'pub fn k() -> u64 { nucleus_store::BTree::open(7).root_page() }\n' >"$st_case/crates/zz-std/src/inc.txt"
  refused B2-INCLUDE-MACRO-ARGUMENT '`include` is used as a bare identifier: it may only be the `include!(…)` directive itself'
  refused B2-VARIABLE-MACRO-CALL 'a macro call whose name is a macro variable (`$x!(…)`) is not allowed in standard-tier code'
  fx
  std 'macro_rules! m { ($a:ident) => { #[$a = "hidden.txt"] pub mod hidden; } }
m!(path);'
  printf 'pub fn h() -> usize { nucleus_store::page::SLOT }\n' >"$st_case/crates/zz-std/src/hidden.txt"
  refused B2-VARIABLE-ATTRIBUTE 'an attribute whose name is a macro variable (`#[$x = …]`) is not allowed in standard-tier code'
  fx
  std 'macro_rules! m { ($a:ident) => { #[cfg_attr(all(), $a = "hidden.txt")] pub mod hidden; } }
m!(path);'
  refused B2-VARIABLE-ATTRIBUTE-CFG 'an attribute whose name is a macro variable (`#[$x = …]`) is not allowed in standard-tier code'
  # The name `path` written in an attribute, its `=` passed by a macro.
  fx
  std 'macro_rules! m { ($e:tt) => { #[path $e "hidden.txt"] pub mod hidden; } }
m!(=);
pub fn k() -> u64 { hidden::h() }'
  printf 'pub fn h() -> u64 { nucleus_store::BTree::open(7).root_page() }\n' >"$st_case/crates/zz-std/src/hidden.txt"
  refused B2-PATH-VALUE-VARIABLE '`path` in an attribute is followed by a macro variable'
  fx
  std 'macro_rules! m { ($e:tt) => { #[cfg_attr(all(), path $e "hidden.txt")] pub mod hidden; } }
m!(=);
pub fn k() -> u64 { hidden::h() }'
  refused B2-PATH-VALUE-VARIABLE-CFG '`path` in an attribute is followed by a macro variable'
  # The name of the attribute and its `=` both passed to the macro.
  fx
  std 'macro_rules! m { ($a:ident, $e:tt) => { #[cfg_attr(all(), $a $e "hidden.txt")] pub mod hidden; } }
m!(path, =);
pub fn k() -> u64 { hidden::h() }'
  refused B2-VARIABLE-ATTRIBUTE-NAME-AND-VALUE 'an attribute whose name is a macro variable (`#[$x = …]`) is not allowed in standard-tier code'
  # The directive under a raw name, and in every bracket, is the directive:
  # judged by its target.
  fx
  std 'pub fn k() -> u64 { r#include!("inc.txt") }'
  refused B2-RAW-INCLUDE '`include!` of `inc.txt` is not allowed in standard-tier code: the lint reads a crate'"'"'s `.rs` files by path, and this target is not a `.rs` file'
  fx
  std 'include!["inc.txt"];'
  refused B2-INCLUDE-BRACKET '`include!` of `inc.txt` is not allowed in standard-tier code: the lint reads a crate'"'"'s `.rs` files by path, and this target is not a `.rs` file'
  fx
  std 'include! { "inc.txt" }'
  refused B2-INCLUDE-BRACE '`include!` of `inc.txt` is not allowed in standard-tier code: the lint reads a crate'"'"'s `.rs` files by path, and this target is not a `.rs` file'
  fx
  std '#[path = "hidden.txt"]
mod hidden;'
  printf 'pub fn h() -> usize { nucleus_store::page::SLOT }\n' >"$st_case/crates/zz-std/src/hidden.txt"
  refused B2-PATH-ATTR '`#[path = …]` of `hidden.txt` is not allowed in standard-tier code: the lint reads a crate'"'"'s `.rs` files by path, and this target is not a `.rs` file'
  fx
  std '#[cfg_attr(unix, path = "hidden.txt")]
mod hidden;'
  refused B2-PATH-ATTR-CFG '`#[path = …]` of `hidden.txt` is not allowed in standard-tier code'
  fx
  std '#[path = "nope.rs"]
mod nope;'
  refused B2-PATH-MISSING 'this target is a file that does not exist'
  fx
  std '#[path = "par\u{74}.rs"]
mod part;'
  crate_file src/part.rs 'pub fn part() {}'
  refused B2-PATH-ESCAPED '`#[path = …]` of `par\u{74}.rs` is not allowed in standard-tier code: the lint reads a crate'"'"'s `.rs` files by path, and this target is a path with an escape in it'
  fx
  std '#[path = "../../../outside.rs"]
mod outside;'
  mkdir -p "$out"
  printf 'pub fn o() -> usize { nucleus_store::page::SLOT }\n' >"$out/outside.rs"
  refused B2-PATH-OUTSIDE '`#[path = …]` of `../../../outside.rs` is not allowed in standard-tier code: the lint reads a crate'"'"'s `.rs` files by path, and this target is outside the crate'"'"'s own directory'
  fx
  std "#[path = \"$out/outside.rs\"]"$'\n''mod outside;'
  refused B2-PATH-ABSOLUTE 'this target is an absolute path'
  # Allowed: a plain .rs literal inside the crate. The first shape is the
  # first real standard-tier crate's (nucleus-wire's example pulls in the
  # tests' support module).
  fx
  std 'pub fn k() -> usize { 0 }'
  crate_file examples/smoke.rs '#[path = "../tests/support/mod.rs"]
mod support;'
  crate_file tests/support/mod.rs 'pub struct Backend;'
  clean B2-CONTROL-PATH-RS
  fx
  std 'include!("part.rs");'
  crate_file src/part.rs 'pub fn part() {}'
  clean B2-CONTROL-INCLUDE-RS
  # The second base is the file's stem directory (src/lib/ here), not the
  # crate's directory: src/part.rs is there, src/lib/part.rs is not.
  fx
  std '#[path = "src/part.rs"]
mod part;'
  crate_file src/part.rs 'pub fn part() {}'
  refused B2-PATH-STEM-MISSING '`#[path = …]` of `src/part.rs` is not allowed in standard-tier code: the lint reads a crate'"'"'s `.rs` files by path, and this target is a file that does not exist'
  fx
  std 'pub const S: &str = include_str!("x.txt");
#[doc = include_str!("x.txt")]
pub struct A;
pub const U: &[u8] = include_bytes!("x.bin");
pub fn h(path: &str) -> &str { path }'
  clean B2-CONTROL-INCLUDE-STR
  fx
  std 'pub fn k() -> usize { 0 }' '[lib]' 'path = "../../shared/lib.rs"'
  mkdir -p "$st_case/shared"
  printf 'pub fn k() -> usize { nucleus_store::page::SLOT }\n' >"$st_case/shared/lib.rs"
  refused B2-LIB-PATH-OUTSIDE 'target `zz_std` (lib): it compiles'

  # B3: renamed dependencies.
  fx
  std 'pub fn k() -> usize { st::page::SLOT }' '[dependencies.st]' "package = 'nucleus-store'" 'path = "../nucleus-store"'
  refused B3-RENAME-SINGLE-QUOTED 'dependency `st`: the core crate `nucleus-store` renamed'
  fx
  std 'pub fn k() -> usize { sx::page::SLOT }' '[dependencies.sx]' 'package = "nucleus\u002dstore"' 'path = "../nucleus-store"'
  refused B3-RENAME-ESCAPED 'dependency `sx`: the core crate `nucleus-store` renamed'
  fx
  # The grep reads only double quotes, so this one reaches the manifest rules.
  std 'pub fn k() -> usize { 0 }' '[dev-dependencies.dv]' "package = 'nucleus-store'" 'path = "../nucleus-store"'
  refused B3-RENAME-DEV-DEP 'dependency `dv` (dev): the core crate `nucleus-store` renamed'
  fx
  std 'pub fn k() -> usize { 0 }'
  printf '[workspace.dependencies]\nst = { package = "nucleus-store", path = "crates/nucleus-store" }\n' >>"$st_case/Cargo.toml"
  refused B3-RENAME-ROOT 'api-surface: renamed core-crate dependencies are not allowed'
  fx
  std 'pub fn k() -> usize { nucleus_store::page::SLOT }'
  allow nucleus_store::page::SLOT
  clean B3-CONTROL-UNRENAMED

  # B4: symbolic links.
  fx
  std 'pub fn k() -> usize { nucleus_store::page::SLOT }'
  rm "$st_case/crates/zz-std/src/lib.rs"
  printf 'pub fn k() -> usize { nucleus_store::page::SLOT }\n' >"$out/b4.rs"
  ln -s "$out/b4.rs" "$st_case/crates/zz-std/src/lib.rs"
  # Refused by the link rule alone: the target rule would refuse this crate
  # too (its lib.rs resolves outside the crate), and must not be reached.
  refused B4-SYMLINK-FILE 'api-surface: a symbolic link under a non-core crate: crates/zz-std/src/lib.rs -> ' 'it compiles'
  fx
  std 'pub fn k() -> usize { 0 }'
  mkdir -p "$out/vendor"
  printf 'pub fn v() -> usize { nucleus_store::page::SLOT }\n' >"$out/vendor/lib.rs"
  ln -s "$out/vendor" "$st_case/crates/zz-std/src/vendor"
  refused B4-SYMLINK-DIR 'api-surface: a symbolic link under a non-core crate: crates/zz-std/src/vendor -> '
  fx
  std 'pub fn k() -> usize { nucleus_store::page::SLOT }'
  mv "$st_case/crates/zz-std" "$out/zz-std"
  ln -s "$out/zz-std" "$st_case/crates/zz-std"
  refused B4-SYMLINK-CRATE-DIR 'api-surface: a symbolic link for a crate directory: crates/zz-std -> '

  # B5: a re-export through spikes/, bench/ or a crate outside the workspace.
  fx
  std 'pub fn k() -> usize { zz_shim::page::SLOT }' '[dependencies.zz-shim]' 'path = "../../spikes/zz-shim"'
  shim spikes/zz-shim zz-shim ../../crates/nucleus-store
  refused B5-SHIM-SPIKES 'dependency `zz-shim`: a path dependency outside `crates/`'
  fx
  std 'pub fn k() -> usize { zz_bshim::page::SLOT }' '[dependencies.zz-bshim]' 'path = "../../bench/zz-bshim"'
  shim bench/zz-bshim zz-bshim ../../crates/nucleus-store
  refused B5-SHIM-BENCH 'dependency `zz-bshim`: a path dependency outside `crates/`'
  fx
  std 'pub fn k() -> usize { shim::page::SLOT }' '[dependencies.shim]' "path = \"$out/shim\""
  shim "$out/shim" shim "$st_case/crates/nucleus-store"
  refused B5-SHIM-OUTSIDE 'dependency `shim`: a path dependency outside `crates/`'
  fx
  std 'pub fn k() -> usize { nucleus_store::page::SLOT }'
  allow nucleus_store::page::SLOT
  clean B5-CONTROL-CORE-PATH-DEP
  # A crate under spikes/ is a workspace member, as the real ones are, and
  # depends on a crate outside the workspace, as e1-bench does on the v2
  # crates. It is not standard-tier code, and no standard-tier crate depends
  # on it: the lint has nothing to say about it.
  fx
  std 'pub fn k() -> usize { nucleus_store::page::SLOT }'
  allow nucleus_store::page::SLOT
  shim spikes/zz-spike zz-spike ../../crates/nucleus-store
  printf '[workspace]\nresolver = "3"\nmembers = ["crates/*", "spikes/*"]\n' >"$st_case/Cargo.toml"
  printf '\n[dependencies.v2]\npath = "%s/v2"\n' "$out" >>"$st_case/spikes/zz-spike/Cargo.toml"
  mkdir -p "$out/v2/src"
  printf '[package]\nname = "v2"\nversion = "0.1.0"\nedition = "2024"\n' >"$out/v2/Cargo.toml"
  printf 'pub fn v() -> u8 { 2 }\n' >"$out/v2/src/lib.rs"
  clean B5-CONTROL-SPIKE-OWN-DEPS

  # B7: a proc-macro crate under crates/ (it needs no dependency at all) or a
  # build script: what they produce is code the lint does not read.
  fx
  proc_macro_crate
  std 'pub fn k() -> u64 { zz_pm::go!() }' 'zz-pm = { path = "../zz-pm" }'
  allow nucleus_store::page::SLOT
  refused B7-PROC-MACRO 'crates/zz-pm/Cargo.toml: target `zz_pm` (proc-macro): a proc-macro crate or a build script is not allowed in a standard-tier crate'
  fx
  std 'pub fn k() -> usize { 0 }'
  crate_file build.rs 'fn main() {}'
  refused B7-BUILD-SCRIPT 'crates/zz-std/Cargo.toml: target `build-script-build` (custom-build): a proc-macro crate or a build script is not allowed in a standard-tier crate'
  fx
  std 'pub fn k() -> usize { 0 }'
  crate_file src/bin/tool.rs 'fn main() {}'
  clean B7-CONTROL-BIN

  # B6: the associated items of an allowlisted type.
  fx
  std 'pub fn f() -> nucleus_store::BTree { nucleus_store::BTree::open(1) }'
  allow nucleus_store::BTree
  refused B6-METHOD-LONG '`nucleus_store::BTree::open` is not in the API allowlist (`open` is an associated item of the listed type `nucleus_store::BTree`; each needs its own entry)'
  fx
  std 'use nucleus_store::BTree;
pub fn f() -> BTree { BTree::open(1) }'
  allow nucleus_store::BTree
  refused B6-METHOD-SHORT '`BTree::open` is `nucleus_store::BTree::open`, which is not in the API allowlist'
  fx
  std 'pub fn f(t: &nucleus_store::BTree) -> u64 { t.root_page() }'
  allow nucleus_store::BTree
  refused B6-METHOD-RECEIVER 'method `root_page` of the listed type `nucleus_store::BTree` is not in the API allowlist'
  fx
  std 'pub fn f(t: &nucleus_store::BTree) -> u64 { t.root_page() }'
  allow nucleus_store::BTree nucleus_store::BTree::root_page
  clean B6-METHOD-LISTED
  fx
  std 'use nucleus_store::BTree::*;'
  allow nucleus_store::BTree
  refused B6-GLOB-BELOW-TYPE 'imports the associated items of the listed type `nucleus_store::BTree`'
  fx
  std 'pub fn f() -> usize { nucleus_store::BTree::CAP }
pub async fn g() -> u64 { nucleus_store::BTree::load().await }'
  allow nucleus_store::BTree
  refused B6-CONST-AND-ASYNC 'api-surface: 2 violation(s).'
  fx
  std 'mod shim { pub use nucleus_store::BTree; }
pub fn f() -> usize { shim::BTree::CAP }
pub fn g() -> BTree { shim::BTree::<u8>::open(1) }'
  allow nucleus_store::BTree
  refused B6-REEXPORTED-SHORT '`BTree::CAP` is `nucleus_store::BTree::CAP`, which is not in the API allowlist'
  fx
  std 'use nucleus_store::BTree;
pub fn f() -> BTree { <BTree>::open(1) }'
  allow nucleus_store::BTree
  refused B6-QUALIFIED '`BTree::open` is `nucleus_store::BTree::open`, which is not in the API allowlist'
  refused B6-QUALIFIED-ONCE '`BTree::open` is `nucleus_store::BTree::open`, which is not in the API allowlist' 'api-surface: 2 violation(s)'
  # The path rule stops at the type before a `>` or a turbofish: the item is
  # not part of the path it read, so the short form must report it.
  fx
  std 'pub fn f() -> nucleus_store::BTree { <nucleus_store::BTree>::open(1) }'
  allow nucleus_store::BTree
  refused B6-QUALIFIED-LONG '`BTree::open` is `nucleus_store::BTree::open`, which is not in the API allowlist' '`nucleus_store::BTree::open` is not in'
  fx
  std 'pub fn f() -> nucleus_store::BTree { nucleus_store::BTree::<u8>::open(1) }'
  allow nucleus_store::BTree
  refused B6-TURBOFISH '`BTree::open` is `nucleus_store::BTree::open`, which is not in the API allowlist'
  # Another name the crate gives the type: `use … as`, a `type` alias, a glob
  # under it, and a re-export that another file uses under a second name.
  fx
  std 'use nucleus_store::BTree as T;
pub fn f() -> T { T::open(1) }'
  allow nucleus_store::BTree
  refused B6-ALIAS-USE '`BTree::open` is `nucleus_store::BTree::open`, which is not in the API allowlist'
  fx
  std 'use nucleus_store::BTree;
type T = BTree;
pub fn f() -> T { T::open(1) }'
  allow nucleus_store::BTree
  refused B6-ALIAS-TYPE '`BTree::open` is `nucleus_store::BTree::open`, which is not in the API allowlist'
  fx
  std 'mod a;
pub use a::Tree as T2;
pub fn f() -> crate::T2 { crate::T2::open(1) }'
  file a.rs 'pub use nucleus_store::BTree as Tree;'
  allow nucleus_store::BTree
  refused B6-ALIAS-REEXPORT '`BTree::open` is `nucleus_store::BTree::open`, which is not in the API allowlist' 'crates/zz-std/src/a.rs:'
  fx
  std 'use nucleus_store::BTree as T;
pub fn f() { let _ = T::*; }'
  allow nucleus_store::BTree
  refused B6-GLOB-UNDER-ALIAS 'imports the associated items of the listed type `nucleus_store::BTree`'
  # `Self`, inside an impl for the type in standard-tier code, is the type.
  fx
  std 'pub trait Ext { fn go() -> usize; }
impl Ext for nucleus_store::BTree {
    fn go() -> usize {
        let _t = Self::open(7);
        <Self>::CAP
    }
}
pub fn k() -> usize {
    <nucleus_store::BTree as Ext>::go()
}'
  allow nucleus_store::BTree
  refused B6-SELF-SHORT 'crates/zz-std/src/lib.rs:4: `Self::open` is `nucleus_store::BTree::open`, which is not in the API allowlist'
  refused B6-SELF-QUALIFIED 'crates/zz-std/src/lib.rs:5: `Self::CAP` is `nucleus_store::BTree::CAP`, which is not in the API allowlist'
  # (`<Self>::CAP` in that impl is refused too, by the rule on a name after
  # `>::`: B6-ANGLE-COLLISION. Here the path form.)
  fx
  std 'pub trait Ext { fn go() -> usize; }
pub struct Thing;
impl Thing {
    pub fn open() -> usize {
        1
    }
    pub const CAP: usize = 2;
}
impl Ext for Thing {
    fn go() -> usize {
        Self::open() + Self::CAP
    }
}'
  allow nucleus_store::BTree
  clean B6-CONTROL-SELF-OWN
  # A method that returns `impl Trait`: its `impl` is a return type, not an impl of its own.
  fx
  std 'pub trait Ext {
    fn go(&self) -> impl core::fmt::Debug;
}
impl Ext for nucleus_store::BTree {
    fn go(&self) -> impl core::fmt::Debug {
        Self::CAP;
        1
    }
}'
  allow nucleus_store::BTree
  refused B6-SELF-IMPL-TRAIT-RETURN 'crates/zz-std/src/lib.rs:6: `Self::CAP` is `nucleus_store::BTree::CAP`, which is not in the API allowlist'
  # A module entry, and a crate-root entry, list the types declared below
  # them: their items are not admitted. (In the fake core crate BTree is
  # declared in tree.rs and re-exported at the root.)
  fx
  std 'use nucleus_store::tree::BTree;
pub fn k() -> u64 {
    let t = BTree::open(7);
    t.root_page()
}'
  allow nucleus_store::tree
  refused B6-MODULE-ENTRY 'crates/zz-std/src/lib.rs:3: `BTree::open` is `nucleus_store::tree::BTree::open`, which is not in the API allowlist'
  fx
  std 'pub fn k() -> u64 { nucleus_store::tree::BTree::open(7) }'
  allow nucleus_store::tree
  refused B6-MODULE-ENTRY-LONG '`nucleus_store::tree::BTree::open` is not in the API allowlist (`open` is an associated item of the listed type `nucleus_store::tree::BTree`; each needs its own entry)'
  allow nucleus_store::tree::BTree::open
  clean B6-MODULE-ENTRY-ITEM-LISTED
  # Under its own entry and a module's at once: an item listed under either
  # path is admitted for the type; the others are not.
  fx
  std 'use nucleus_store::BTree;
pub fn k() -> u64 {
    let t = BTree::open(7);
    t.root_page()
}'
  allow nucleus_store::tree nucleus_store::BTree nucleus_store::BTree::open
  refused B6-TYPE-AND-MODULE-ENTRY 'crates/zz-std/src/lib.rs:4: method `root_page` of the listed type `nucleus_store::tree::BTree` is not in the API allowlist' 'api-surface: 2 violation(s)'
  fx
  std 'use nucleus_store::BTree;
pub fn k() -> u64 {
    let t = BTree::open(7);
    t.root_page()
}'
  allow nucleus_store
  refused B6-ROOT-ENTRY '`BTree::open` is `nucleus_store::tree::BTree::open`, which is not in the API allowlist'
  std 'use nucleus_store::BTree::open;
pub fn k() -> u64 {
    open(7).root_page()
}'
  refused B6-ROOT-ENTRY-LONG '`nucleus_store::BTree::open` is not in the API allowlist (`open` is an associated item of the listed type `nucleus_store::tree::BTree`; each needs its own entry)'
  # A name bound inside a macro's body, under a fixed name, is followed like any other.
  fx
  std 'macro_rules! m {
    () => {
        use nucleus_store::BTree as T;
    };
}
m!();
pub fn k() -> u64 {
    T::open(7).root_page()
}'
  allow nucleus_store::BTree
  refused B6-ALIAS-IN-MACRO '`BTree::open` is `nucleus_store::BTree::open`, which is not in the API allowlist'
  fx
  std 'macro_rules! m {
    () => {
        pub type T = nucleus_store::BTree;
    };
}
m!();
pub fn k() -> usize {
    T::CAP
}'
  allow nucleus_store::BTree
  refused B6-TYPE-ALIAS-IN-MACRO '`BTree::CAP` is `nucleus_store::BTree::CAP`, which is not in the API allowlist'
  # A name a macro passes cannot be followed: binding one for the type is refused.
  fx
  std 'macro_rules! m {
    ($n:ident) => {
        pub type $n = nucleus_store::BTree;
    };
}
m!(T);
pub fn k() -> usize {
    let _t = T::open(7);
    T::CAP
}'
  allow nucleus_store::BTree
  refused B6-TYPE-ALIAS-MACRO-VARIABLE 'crates/zz-std/src/lib.rs:3: a `type` item whose name is a macro variable makes a name for the listed type `nucleus_store::BTree`'
  fx
  std 'macro_rules! m {
    ($n:ident) => {
        pub use nucleus_store::BTree as $n;
    };
}
m!(T);
pub fn k() -> usize {
    T::CAP
}'
  allow nucleus_store::BTree
  refused B6-USE-MACRO-VARIABLE 'crates/zz-std/src/lib.rs:3: a `use` item whose name is a macro variable makes a name for the listed type `nucleus_store::BTree`'
  # A name of the listed type is not handed to a macro as an argument: a macro
  # can step from it into an item (`$t::open`). The type's own name; `Self`.
  fx
  std 'use nucleus_store::BTree;
macro_rules! call {
    ($t:ident) => {
        $t::open(7)
    };
}
pub fn k() -> u64 {
    let _t: BTree = call!(BTree);
    1
}'
  allow nucleus_store::BTree
  refused B6-NAME-TO-MACRO 'crates/zz-std/src/lib.rs:8: `BTree` is a name for the listed type `nucleus_store::BTree`, handed to a macro as an argument'
  fx
  std 'macro_rules! call {
    ($t:ident) => {
        $t::open(7)
    };
}
pub trait Ext {
    fn go() -> u64;
}
impl Ext for nucleus_store::BTree {
    fn go() -> u64 {
        call!(Self)
    }
}
pub fn k() -> u64 {
    <nucleus_store::BTree as Ext>::go()
}'
  allow nucleus_store::BTree
  refused B6-SELF-TO-MACRO 'crates/zz-std/src/lib.rs:11: `Self` is a name for the listed type `nucleus_store::BTree`, handed to a macro as an argument'
  # A listed type used as a type, or as a path to a listed item, inside a
  # macro's arguments is ordinary use.
  fx
  std 'use nucleus_store::BTree;
pub fn k() -> bool {
    assert!(core::mem::size_of::<BTree>() > 0);
    assert!(core::mem::size_of::<Vec<BTree>>() > 0);
    let _ = format!("{}", BTree::new());
    true
}'
  allow nucleus_store::BTree nucleus_store::BTree::new
  clean B6-CONTROL-TYPE-IN-MACRO-ARGS
  # `Self` reached through a macro: the item is written in a rule, and lands
  # inside an impl for the type where the macro is invoked.
  fx
  std 'macro_rules! go {
    () => {
        Self::open(7)
    };
}
pub trait Ext {
    fn go() -> u64;
}
impl Ext for nucleus_store::BTree {
    fn go() -> u64 {
        let _t = go!();
        1
    }
}
pub fn k() -> u64 {
    <nucleus_store::BTree as Ext>::go()
}'
  allow nucleus_store::BTree
  refused B6-SELF-IN-MACRO 'crates/zz-std/src/lib.rs:11: macro `go!` is invoked inside an impl for the listed type `nucleus_store::BTree`, and its body reaches an item of the type through `Self`'
  # Through two macros, whose rules are in another file of the crate: the
  # invocation is refused, the rules are not.
  fx
  std 'mod macros;
pub trait Ext {
    fn go() -> u64;
}
impl Ext for nucleus_store::BTree {
    fn go() -> u64 {
        outer!()
    }
}
pub fn k() -> u64 {
    <nucleus_store::BTree as Ext>::go()
}'
  file macros.rs 'macro_rules! outer {
    () => {
        inner!()
    };
}
macro_rules! inner {
    () => {
        Self::CAP as u64
    };
}'
  allow nucleus_store::BTree
  refused B6-SELF-IN-NESTED-MACROS 'crates/zz-std/src/lib.rs:7: macro `outer!` is invoked inside an impl for the listed type `nucleus_store::BTree`, and its body reaches an item of the type through `Self`' 'crates/zz-std/src/macros.rs:'
  # Free: the same rule invoked in an impl for the crate's own type; a rule
  # with no `Self` in one for the listed type.
  fx
  std 'macro_rules! go {
    () => {
        Self::open(7)
    };
}
macro_rules! m {
    () => {
        fn l(&self) -> u64 {
            1
        }
    };
}
pub struct Thing;
impl Thing {
    pub fn open() -> u64 {
        1
    }
}
pub trait Ext {
    fn go() -> u64;
}
impl Ext for Thing {
    fn go() -> u64 {
        let _ = go!();
        1
    }
}
impl Ext for nucleus_store::BTree {
    fn go() -> u64 {
        m!();
        1
    }
}'
  allow nucleus_store::BTree
  clean B6-CONTROL-MACRO-SELF
  # A type alias to `Self`, inside an impl for the type, is a name for the type.
  fx
  std 'pub trait Ext {
    fn go() -> usize;
}
impl Ext for nucleus_store::BTree {
    fn go() -> usize {
        type X = Self;
        X::CAP
    }
}
pub fn k() -> usize {
    <nucleus_store::BTree as Ext>::go()
}'
  allow nucleus_store::BTree
  refused B6-ALIAS-TO-SELF 'crates/zz-std/src/lib.rs:7: `BTree::CAP` is `nucleus_store::BTree::CAP`, which is not in the API allowlist'
  # An item's name is not passed to a macro that steps into it from a listed
  # type's name, from `Self`, or from a receiver: the item would then be
  # written nowhere the path rules look.
  fx
  std 'use nucleus_store::BTree;
macro_rules! c {
    ($f:ident) => {
        BTree::$f
    };
}
pub fn k() -> usize {
    c!(CAP)
}'
  allow nucleus_store::BTree
  refused B6-ITEM-NAME-TO-MACRO 'crates/zz-std/src/lib.rs:4: `BTree::$…` steps from the listed type `nucleus_store::BTree` into an item whose name a macro passes'
  refused B6-ITEM-NAME-TO-MACRO-ARGUMENT 'crates/zz-std/src/lib.rs:8: macro `c!` is given `CAP`, a name withheld from the listed type `nucleus_store::BTree`, and its rules are the crate'"'"'s own'
  fx
  std 'macro_rules! c {
    ($f:ident) => {
        Self::$f
    };
}
pub trait Ext {
    fn go() -> usize;
}
impl Ext for nucleus_store::BTree {
    fn go() -> usize {
        c!(CAP)
    }
}
pub fn k() -> usize {
    <nucleus_store::BTree as Ext>::go()
}'
  allow nucleus_store::BTree
  refused B6-SELF-ITEM-NAME-TO-MACRO 'crates/zz-std/src/lib.rs:11: macro `c!` is invoked inside an impl for the listed type `nucleus_store::BTree`, and its body reaches an item of the type through `Self` whose name a macro passes'
  fx
  std 'use nucleus_store::BTree;
macro_rules! call {
    ($x:expr, $m:ident) => {
        $x.$m()
    };
}
pub fn k(t: &BTree) -> u64 {
    call!(t, root_page)
}'
  allow nucleus_store::BTree
  refused B6-METHOD-NAME-TO-MACRO 'crates/zz-std/src/lib.rs:8: macro `call!` is given `root_page`, a name withheld from the listed type `nucleus_store::BTree`, and its rules are the crate'"'"'s own'
  # Free: a macro of the toolchain has no rules in this crate, whatever it is
  # given. A macro of the crate is refused whatever its rules look like: the
  # step can be assembled from what the rules are given, the `.` itself.
  fx
  std 'pub fn k(new: u64, root_page: u64) -> String {
    assert!(root_page > 0);
    format!("{}", new)
}'
  allow nucleus_store::BTree
  clean B6-CONTROL-WITHHELD-NAME-IN-MACRO
  fx
  std 'macro_rules! join {
    ($a:expr, $d:tt, $b:ident) => {
        $a $d $b ()
    };
}
macro_rules! call {
    ($x:expr, $m:ident) => {
        join!($x, ., $m)
    };
}
pub fn k() -> u64 {
    let t = nucleus_store::BTree::new();
    call!(t, root_page)
}'
  allow nucleus_store::BTree nucleus_store::BTree::new
  refused B6-NAME-TO-CRATE-MACRO 'crates/zz-std/src/lib.rs:13: macro `call!` is given `root_page`, a name withheld from the listed type `nucleus_store::BTree`, and its rules are the crate'"'"'s own' 'crates/zz-std/src/lib.rs:5:'
  fx
  std 'macro_rules! ignore {
    ($x:ident) => {
        ()
    };
}
pub fn k(root_page: u64) {
    ignore!(root_page);
}'
  allow nucleus_store::BTree
  refused B6-NAME-TO-CRATE-MACRO-IGNORING 'crates/zz-std/src/lib.rs:7: macro `ignore!` is given `root_page`, a name withheld from the listed type `nucleus_store::BTree`, and its rules are the crate'"'"'s own'
  # A metavariable's own name (`$root_page`) is not an argument.
  fx
  std 'macro_rules! ignore {
    ($x:ident) => {
        ()
    };
}
macro_rules! outer {
    ($root_page:ident) => {
        ignore!($root_page)
    };
}
pub fn k() {
    outer!(y);
}'
  allow nucleus_store::BTree
  clean B6-CONTROL-METAVARIABLE-OWN-NAME
  # The gate's control crate: the toolchain's macros, given variables named
  # like withheld items.
  fx
  std 'pub fn k(open: u64, root_page: u64, CAP: usize) -> String {
    assert!(open > 0);
    assert_eq!(root_page, root_page);
    debug_assert!(CAP < 100);
    let v = vec![open, root_page];
    println!("{open} {root_page} {}", CAP);
    format!("{:?} {}", v, open)
}
pub fn s() -> usize {
    core::mem::size_of::<nucleus_store::BTree>()
}'
  allow nucleus_store::BTree
  clean B6-CONTROL-TOOLCHAIN-MACROS

  # A name a core crate gives a listed type: a projection it declares
  # (`impl Env for MemEnv { type File = BTree; }`), a re-export. The standard
  # crate never writes that the name is the type.
  fx
  printf 'pub mod proj {
    pub trait Env {
        type File;
    }
    pub struct MemEnv;
    impl Env for MemEnv {
        type File = crate::BTree;
    }
    pub use crate::BTree as Handle;
}
' >>"$st_case/crates/nucleus-store/src/lib.rs"
  std 'use nucleus_store::proj::{Env, MemEnv, Handle};
type Y = <MemEnv as Env>::File;
pub fn k() -> usize {
    let _ = Y::open(7);
    Y::CAP + Handle::CAP
}'
  allow nucleus_store::BTree nucleus_store::proj
  refused B6-NAME-FROM-CORE-CRATE 'crates/zz-std/src/lib.rs:4: `BTree::open` is `nucleus_store::BTree::open`, which is not in the API allowlist'
  refused B6-NAME-FROM-CORE-CRATE-COUNT 'api-surface: 3 violation(s)'
  fx
  std 'use nucleus_store::proj::{Env, MemEnv, Handle};
type Y = <MemEnv as Env>::File;
pub fn k() -> usize {
    let _ = Y::open(7);
    Y::CAP + Handle::CAP
}'
  allow nucleus_store::BTree::open nucleus_store::BTree::CAP nucleus_store::proj
  clean B6-CONTROL-NAME-FROM-CORE-CRATE
  fx
  printf 'pub mod proj {
    pub trait Env {
        type File;
    }
    pub struct MemEnv;
    impl Env for MemEnv {
        type File = crate::BTree;
    }
}
' >>"$st_case/crates/nucleus-store/src/lib.rs"
  std 'use nucleus_store::proj::{Env, MemEnv};
pub fn k() -> usize {
    <MemEnv as Env>::File::CAP
}'
  allow nucleus_store::BTree nucleus_store::proj
  refused B6-NAME-FROM-CORE-CRATE-BRACKETED 'crates/zz-std/src/lib.rs:3: `BTree::CAP` is `nucleus_store::BTree::CAP`' 'goes through'

  # A type reached through a type-level identity: a generic alias whose right
  # side never names it, an associated type that is the type itself. A
  # withheld name is refused after `>::`, whatever stands inside the brackets.
  fx
  std 'pub type Id<A> = A;
pub fn k() -> usize {
    <Id<nucleus_store::BTree>>::CAP
}'
  allow nucleus_store::BTree
  refused B6-ANGLE-GENERIC-ALIAS 'crates/zz-std/src/lib.rs:3: `CAP` follows `>::` and is withheld from the listed type `nucleus_store::BTree`'
  fx
  std 'pub type Id<A> = A;
use nucleus_store::BTree;
pub fn k() -> usize {
    <Id<BTree>>::CAP
}'
  allow nucleus_store::BTree
  refused B6-ANGLE-IMPORTED-ALIAS 'crates/zz-std/src/lib.rs:4: `CAP` follows `>::` and is withheld from the listed type `nucleus_store::BTree`'
  fx
  std 'pub trait Same {
    type Me;
}
impl<A> Same for A {
    type Me = A;
}
pub fn k() -> usize {
    let _t = <<nucleus_store::BTree as Same>::Me>::open(7);
    <<nucleus_store::BTree as Same>::Me>::CAP
}'
  allow nucleus_store::BTree
  refused B6-ANGLE-PROJECTION '`open` follows `>::` and is withheld from the listed type `nucleus_store::BTree`' '`BTree::open` is'
  refused B6-ANGLE-PROJECTION-CONST 'crates/zz-std/src/lib.rs:9: `CAP` follows `>::` and is withheld from the listed type `nucleus_store::BTree`' 'api-surface: 3 violation(s)'
  # Narrowed (the third REWORK, finding 4): a turbofish, or generic arguments,
  # on a head the lint can vouch for are the toolchain's or the crate's own,
  # and free. The first version refused them as the collision, which cost
  # nucleus-wire six `Vec::<…>::new()` paths and no remedy but listing `new`
  # on every listed type that has it.
  fx
  std 'pub fn k() -> Vec<u8> {
    Vec::<u32>::new()
}'
  allow nucleus_store::BTree
  clean B6-CONTROL-TURBOFISH-PRELUDE
  fx
  std 'use std::collections::HashMap;
pub fn k() -> usize {
    Vec::<u32>::new().len() + HashMap::<String, u8>::new().len() + Vec::<u8>::with_capacity(4).len()
}'
  allow nucleus_store::BTree
  clean B6-CONTROL-TURBOFISH-STDLIB
  fx
  std 'pub struct Wrap<A>(pub A);
impl<A> Wrap<A> {
    pub const CAP: usize = 1;
}
pub fn k() -> usize {
    Wrap::<u8>::CAP + Wrap<u8>::CAP
}'
  allow nucleus_store::BTree
  clean B6-CONTROL-GENERIC-ARGS-OWN-TYPE
  fx
  std 'pub fn k() -> Vec<u8> {
    Vec::<u8>::new()
}'
  allow nucleus_store::BTree::new
  clean B6-CONTROL-ANGLE-LISTED
  # The path goes on past the item: judged again, segment by segment.
  fx
  std 'pub fn k() -> u8 {
    Vec::<u8>::IntoIter::new().count() as u8
}'
  allow nucleus_store::BTree
  refused B6-TURBOFISH-THEN-PROJECTION 'crates/zz-std/src/lib.rs:2: `new` is withheld from the listed type `nucleus_store::BTree`, and the path to it is `Vec::IntoIter::new`: its segment `IntoIter` is not one the lint can vouch for'
  # An alias made by a macro is no proven head: the listed type inside the
  # turbofish is read by the short form.
  fx
  std 'macro_rules! mk {
    ($n:ident) => {
        pub type $n<A> = A;
    };
}
mk!(V2);
pub fn k() -> usize {
    V2::<nucleus_store::BTree>::CAP
}'
  allow nucleus_store::BTree
  refused B6-ALIAS-BY-MACRO-TURBOFISH 'crates/zz-std/src/lib.rs:8: `BTree::CAP` is `nucleus_store::BTree::CAP`'

  # Rule H (the third REWORK). A withheld name after `::` is refused unless
  # the path's head is proved to be something other than a listed type: a type
  # or a module the crate declares, a name of the prelude, another crate's
  # root, and each segment between. Anything else may be the listed type
  # behind a type alias, a generic parameter's associated type or a
  # projection. Its gate's N7 and N7b: a shorthand projection off a generic
  # parameter.
  fx
  std 'pub trait Same {
    type Me;
}
impl<A> Same for A {
    type Me = A;
}
fn g<T: Same<Me = nucleus_store::BTree>>() -> usize {
    T::Me::CAP
}
pub fn k() -> usize {
    g::<nucleus_store::BTree>()
}'
  allow nucleus_store::BTree
  refused B6-HEAD-GENERIC-PARAMETER 'crates/zz-std/src/lib.rs:8: `CAP` is withheld from the listed type `nucleus_store::BTree`, and the path to it is `T::Me::CAP`: its segment `T` is not one the lint can vouch for'
  fx
  std 'fn g<T: IntoIterator<Item = nucleus_store::BTree>>() -> usize {
    T::Item::CAP
}
pub fn k() -> usize {
    g::<Option<nucleus_store::BTree>>()
}'
  allow nucleus_store::BTree
  refused B6-HEAD-STD-SHORTHAND 'crates/zz-std/src/lib.rs:2: `CAP` is withheld from the listed type `nucleus_store::BTree`, and the path to it is `T::Item::CAP`: its segment `T` is not one the lint can vouch for'
  # A type alias is no proven head, whatever it stands for.
  fx
  std 'pub type Y = u8;
pub fn k() -> usize {
    Y::CAP
}'
  allow nucleus_store::BTree
  refused B6-HEAD-ALIAS-PLAIN 'crates/zz-std/src/lib.rs:3: `CAP` is withheld from the listed type `nucleus_store::BTree`, and the path to it is `Y::CAP`: its segment `Y` is not one the lint can vouch for'
  # `use … as X` binds `X`, not the name it imports: `Arc` is still the
  # toolchain's (the real v2 crate writes `use std::sync::Arc as StdArc;`),
  # and `StdArc` is a name the crate binds, never proven.
  fx
  std 'use std::sync::Arc;
mod m {
    use std::sync::Arc as StdArc;
    pub fn q() {}
}
pub fn k() -> usize {
    let a = Arc::<u8>::new(5);
    let b = StdArc::<u8>::new(5);
    *a as usize + *b as usize
}'
  allow nucleus_store::BTree
  refused B6-HEAD-USE-AS-NAME 'crates/zz-std/src/lib.rs:8: `new` follows `>::` and is withheld from the listed type `nucleus_store::BTree`' '`crates/zz-std/src/lib.rs:7:'
  # The control: the same import, and `Arc` alone: its turbofish is free.
  fx
  std 'use std::sync::Arc;
mod m {
    use std::sync::Arc as StdArc;
    pub fn q() {}
}
pub fn k() -> usize {
    let a = Arc::<u8>::new(5);
    *a as usize
}'
  allow nucleus_store::BTree
  clean B6-CONTROL-FOREIGN-RENAMED-ELSEWHERE
  # The bound name, when a declared type in another module shares it: the
  # second route of the audit, through `use … as` instead of `type`.
  fx
  std 'pub mod s {
    pub struct Id;
}
pub type self_id<A> = A;
use crate::self_id as Id;
pub trait Same {
    type Me;
}
impl<A> Same for A {
    type Me = A;
}
fn g<T: Same<Me = nucleus_store::BTree>>() -> usize {
    Id::<T::Me>::CAP
}
pub fn k() -> usize {
    g::<nucleus_store::BTree>()
}
'
  allow nucleus_store::BTree
  refused B6-HEAD-USE-AS-NAME-SHARED 'crates/zz-std/src/lib.rs:13: `CAP` follows `>::` and is withheld from the listed type `nucleus_store::BTree`'
  # The same by name, with a declared type of that name in another module:
  # the binding wins, the declaration does not vouch for the name.
  fx
  std 'pub mod s {
    pub struct Id;
}
pub type Id<A> = A;
pub trait Same {
    type Me;
}
impl<A> Same for A {
    type Me = A;
}
fn g<T: Same<Me = nucleus_store::BTree>>() -> usize {
    Id::<T::Me>::CAP
}
pub fn k() -> usize {
    g::<nucleus_store::BTree>()
}'
  allow nucleus_store::BTree
  refused B6-HEAD-ALIAS-SAME-NAME-DECLARED 'crates/zz-std/src/lib.rs:12: `CAP` follows `>::` and is withheld from the listed type `nucleus_store::BTree`'
  fx
  std 'pub type Id<A> = A;
pub fn k() -> usize {
    Id::<u8>::CAP
}'
  allow nucleus_store::BTree
  refused B6-HEAD-ALIAS-TURBOFISH 'crates/zz-std/src/lib.rs:3: `CAP` follows `>::` and is withheld from the listed type `nucleus_store::BTree`'
  # A module the crate does not declare.
  fx
  std 'pub fn k() -> usize {
    crate::m::CAP
}'
  allow nucleus_store::BTree
  refused B6-HEAD-UNDECLARED-MODULE 'crates/zz-std/src/lib.rs:2: `CAP` is withheld from the listed type `nucleus_store::BTree`, and the path to it is `crate::m::CAP`: its segment `m` is not one the lint can vouch for'
  # Proven heads: a type and a module the crate declares, under `crate`,
  # `self`, `::`, and the prelude.
  fx
  std 'pub struct Thing;
impl Thing {
    pub const CAP: usize = 3;
}
pub mod m {
    pub const CAP: usize = 2;
}
pub fn k() -> usize {
    Thing::CAP + crate::m::CAP + self::m::CAP + ::m::CAP + u8::MAX as usize + core::option::Option::<u8>::None.unwrap_or(0) as usize
}'
  allow nucleus_store::BTree
  clean B6-CONTROL-HEAD-VOUCHED
  # A name imported from std without `as`, used as a path's root: std's whole.
  fx
  std 'use std::thread;
use std::collections::HashMap;
pub fn k() -> usize {
    thread::Builder::new().spawn(|| ()).is_err() as usize + HashMap::<String, u8>::new().len()
}'
  allow nucleus_store::BTree
  clean B6-CONTROL-FOREIGN-IMPORT
  # A module that gives its name to a function too: a function has no
  # associated items, so the name is still the module's as a path's head.
  fx
  std 'pub mod catalog {
    pub struct Stat;
}
impl catalog::Stat {
    pub const CAP: usize = 3;
    pub fn new() -> Self {
        catalog::Stat
    }
}
pub fn catalog() -> usize {
    catalog::Stat::CAP
}'
  allow nucleus_store::BTree
  clean B6-CONTROL-MODULE-NAMED-LIKE-FN

  # `Self` in an impl whose self type the lint cannot resolve to a type of its
  # own (its gate's N4): it may be the listed type, and is judged as one.
  fx
  std 'pub type Id<A> = A;
pub trait Ext {
    fn c() -> usize;
}
impl Ext for Id<nucleus_store::BTree> {
    fn c() -> usize {
        let _t = Self::open(7);
        Self::CAP
    }
}'
  allow nucleus_store::BTree
  refused B6-SELF-UNRESOLVED-ALIAS 'crates/zz-std/src/lib.rs:7: `Self::open`: `Self` is the self type of an impl whose head the lint cannot vouch for (a type alias, a generic parameter, a projection or a name it cannot place), so it may be the listed type `nucleus_store::BTree`, and `open` is withheld from that type'
  refused B6-SELF-UNRESOLVED-ALIAS-CONST 'crates/zz-std/src/lib.rs:8: `Self::CAP`: `Self` is the self type of an impl whose head the lint cannot vouch for' 'follows `>::`'
  fx
  std 'pub trait Same {
    type Me;
}
impl<A> Same for A {
    type Me = A;
}
pub trait Ext {
    fn c() -> usize;
}
impl<T: Same<Me = nucleus_store::BTree>> Ext for T {
    fn c() -> usize {
        Self::Me::CAP
    }
}'
  allow nucleus_store::BTree
  refused B6-SELF-UNRESOLVED-GENERIC 'crates/zz-std/src/lib.rs:12: `CAP` is withheld from the listed type `nucleus_store::BTree`, and the path to it is `Self::Me::CAP`: its segment `Me` is not one the lint can vouch for'
  fx
  std 'pub type Id<A> = A;
pub trait Ext {
    fn c() -> usize;
}
impl Ext for Id<nucleus_store::BTree> {
    fn c() -> usize {
        let _ = Self::$f;
        0
    }
}'
  allow nucleus_store::BTree
  refused B6-SELF-UNRESOLVED-VARIABLE 'crates/zz-std/src/lib.rs:7: `Self::$…` steps from a self type the lint cannot resolve, which may be the listed type `nucleus_store::BTree`'
  fx
  std 'pub type Id<A> = A;
pub trait Ext {
    fn c() -> usize;
}
impl Ext for Id<nucleus_store::BTree> {
    fn c() -> usize {
        let _ = call!(Self);
        0
    }
}'
  allow nucleus_store::BTree
  refused B6-SELF-UNRESOLVED-ARGUMENT 'crates/zz-std/src/lib.rs:7: `Self` is handed to a macro as an argument inside an impl whose self type the lint cannot resolve'
  fx
  std 'macro_rules! go {
    () => {
        Self::CAP
    };
}
pub type Id<A> = A;
pub trait Ext {
    fn c() -> usize;
}
impl Ext for Id<nucleus_store::BTree> {
    fn c() -> usize {
        go!()
    }
}'
  allow nucleus_store::BTree
  refused B6-SELF-UNRESOLVED-MACRO 'crates/zz-std/src/lib.rs:12: macro `go!` is invoked inside an impl whose self type the lint cannot resolve to a type of its own, so `Self` there may be the listed type `nucleus_store::BTree`, and its body reaches an item of the type through `Self`'
  # An alias under a crate root's own name (`std` here; a dependency's is
  # the same to rustc): an impl whose self type is written with it is not
  # resolved.
  fx
  std 'pub type std<A> = A;
pub trait Ext {
    fn c() -> usize;
}
impl Ext for std<nucleus_store::BTree> {
    fn c() -> usize {
        Self::CAP
    }
}
'
  allow nucleus_store::BTree
  refused B6-SELF-RESOLVED-BY-ALIAS-NAMED-LIKE-A-ROOT 'crates/zz-std/src/lib.rs:7: `Self::CAP`: `Self` is the self type of an impl whose head the lint cannot vouch for'
  # Resolved: a reference's referent (rustc reaches no inherent item of it
  # through the reference), the prelude, a type the crate declares.
  fx
  std 'pub trait Ext {
    fn c() -> usize;
}
pub struct Thing;
impl Thing {
    pub const CAP: usize = 1;
}
impl Ext for &nucleus_store::BTree {
    fn c() -> usize {
        0
    }
}
impl Ext for Vec<nucleus_store::BTree> {
    fn c() -> usize {
        Self::new().len()
    }
}
impl Ext for Thing {
    fn c() -> usize {
        Self::CAP
    }
}'
  allow nucleus_store::BTree nucleus_store::BTree::new
  clean B6-CONTROL-SELF-RESOLVED
  # `impl Trait` in a method's signature is no impl block. Read as one (an
  # `impl` keyword anywhere), the method's body passed for the block, and
  # `Self` in it for another type's: these two compiled and passed the third
  # round's lint clean.
  fx
  std 'pub trait Ext { fn c(x: impl Copy) -> usize; }
impl Ext for nucleus_store::BTree {
    fn c(_x: impl Copy) -> usize {
        Self::CAP
    }
}'
  allow nucleus_store::BTree
  refused B6-SELF-IMPL-TRAIT-ARGUMENT 'crates/zz-std/src/lib.rs:4: `Self::CAP` is `nucleus_store::BTree::CAP`'
  fx
  std 'pub trait Ext { fn c() -> Box<impl Copy>; }
impl Ext for nucleus_store::BTree {
    fn c() -> Box<impl Copy> {
        let _ = Self::CAP;
        Box::new(1)
    }
}'
  allow nucleus_store::BTree
  refused B6-SELF-BOX-IMPL-TRAIT-RETURN 'crates/zz-std/src/lib.rs:4: `Self::CAP` is `nucleus_store::BTree::CAP`'
  # Between `Self` and the name, a segment may be the listed type in an impl
  # for a declared type too (`type Me = BTree;` is legal there): the alias
  # reader binds `Me` by name, and the item is reported under the type's own.
  fx
  std 'pub trait Same { type Me; }
pub struct Thing;
impl Same for Thing { type Me = nucleus_store::BTree; }
pub trait Ext { fn c() -> usize; }
impl Ext for Thing {
    fn c() -> usize {
        Self::Me::CAP
    }
}'
  allow nucleus_store::BTree
  refused B6-SELF-OWN-TYPE-PROJECTION 'crates/zz-std/src/lib.rs:7: `BTree::CAP` is `nucleus_store::BTree::CAP`'

  # Rule M (the third REWORK). A withheld name is refused wherever it stands
  # in the invocation of a macro the crate defines: a rule can match a literal
  # prefix or suffix, or take the tokens whole, so no position is free. Its
  # gate's N5, N6, N15, N11 and N8.
  fx
  std 'macro_rules! call {
    ($x:expr, x::$m:ident) => {
        $x.$m()
    };
}
pub fn k() -> u64 {
    let t = nucleus_store::BTree::new();
    call!(t, x::root_page)
}'
  allow nucleus_store::BTree nucleus_store::BTree::new
  refused B6-NAME-IN-MACRO-PREFIXED 'crates/zz-std/src/lib.rs:8: macro `call!` is given `root_page`, a name withheld from the listed type `nucleus_store::BTree`'
  fx
  std 'macro_rules! call { ($x:expr, < $m:ident) => { $x.$m() } }
pub fn k() -> u64 { let t = nucleus_store::BTree::new(); call!(t, < root_page) }'
  allow nucleus_store::BTree nucleus_store::BTree::new
  refused B6-NAME-IN-MACRO-AFTER-LT 'crates/zz-std/src/lib.rs:2: macro `call!` is given `root_page`'
  fx
  std 'macro_rules! call { ($x:expr, $m:ident :: x) => { $x.$m() } }
pub fn k() -> u64 { let t = nucleus_store::BTree::new(); call!(t, root_page::x) }'
  allow nucleus_store::BTree nucleus_store::BTree::new
  refused B6-NAME-IN-MACRO-SUFFIXED 'crates/zz-std/src/lib.rs:2: macro `call!` is given `root_page`'
  fx
  std 'macro_rules! call { ($x:expr, . $m:ident) => { $x.$m() } }
pub fn k() -> u64 { let t = nucleus_store::BTree::new(); call!(t, .root_page) }'
  allow nucleus_store::BTree nucleus_store::BTree::new
  refused B6-NAME-IN-MACRO-AFTER-DOT 'crates/zz-std/src/lib.rs:2: macro `call!` is given `root_page`' 'method `root_page` of the listed type'
  fx
  std 'macro_rules! call { ($x:expr, $m:ident) => { $x.$m() } }
pub fn k() -> u64 { let t = nucleus_store::BTree::new(); call!(t, r#root_page) }'
  allow nucleus_store::BTree nucleus_store::BTree::new
  refused B6-NAME-IN-MACRO-RAW 'crates/zz-std/src/lib.rs:2: macro `call!` is given `root_page`'
  fx
  std 'macro_rules! m { ($e:expr) => { $e } }
pub fn k() -> usize {
    m!(T::CAP)
}'
  allow nucleus_store::BTree
  refused B6-NAME-IN-MACRO-PATH 'crates/zz-std/src/lib.rs:3: macro `m!` is given `CAP`, a name withheld from the listed type `nucleus_store::BTree`' 'the path to it is'
  # Inside a macro of the toolchain that the crate macro takes whole, and
  # inside a rule.
  fx
  std 'macro_rules! m { ($e:expr) => { $e } }
pub fn k(root_page: u64) -> String {
    m!(format!("{}", root_page))
}'
  allow nucleus_store::BTree
  refused B6-NAME-IN-MACRO-NESTED 'crates/zz-std/src/lib.rs:3: macro `m!` is given `root_page`'
  fx
  std 'macro_rules! inner { ($x:expr) => { () } }
macro_rules! outer { () => { inner!(CAP) } }
pub fn k() {
    outer!();
}'
  allow nucleus_store::BTree
  refused B6-NAME-IN-MACRO-IN-RULE 'crates/zz-std/src/lib.rs:2: macro `inner!` is given `CAP`'
  # The toolchain's macros, given the same tokens: free.
  fx
  std 'pub mod x {
    pub const root_page: u64 = 1;
}
pub fn k(root_page: u64) -> u64 {
    assert_eq!(x::root_page, 1);
    assert_eq!(root_page, 2);
    root_page
}'
  allow nucleus_store::BTree
  clean B6-CONTROL-TOOLCHAIN-ANYWHERE

  # Rule T (the third REWORK). In a rule, a withheld name that a macro
  # variable or a repetition stands next to is refused: what the macro is
  # given can join the path. Its gate's N9, N10 and N10b.
  fx
  std 'macro_rules! m {
    ($a:tt) => {
        nucleus_store::BTree $a CAP
    };
}
pub fn k() -> usize {
    m!(::)
}'
  allow nucleus_store::BTree
  refused B6-NAME-AFTER-PIECE 'crates/zz-std/src/lib.rs:3: `CAP` is withheld from the listed type `nucleus_store::BTree`, and in this rule it follows a macro variable or a repetition directly'
  fx
  std 'pub type Id<A> = A;
macro_rules! m { ($a:tt) => { <Id<nucleus_store::BTree> $a :: CAP } }
pub fn k() -> usize { m!(>) }'
  allow nucleus_store::BTree
  refused B6-NAME-AFTER-PIECE-COLONS 'crates/zz-std/src/lib.rs:2: `CAP` is withheld from the listed type `nucleus_store::BTree`, and the path to it is rooted in something the lint cannot read as a type'
  fx
  std 'macro_rules! m { ($a:tt) => { <nucleus_store::BTree $a :: CAP } }
pub fn k() -> usize { m!(>) }'
  allow nucleus_store::BTree
  refused B6-NAME-AFTER-PIECE-ANGLE 'crates/zz-std/src/lib.rs:1: `CAP` is withheld from the listed type `nucleus_store::BTree`, and the path to it is rooted in something the lint cannot read as a type'
  fx
  std 'macro_rules! c { ($t:path) => { $t::CAP } }
pub fn k() -> usize { c!(x) }'
  allow nucleus_store::BTree
  refused B6-NAME-AFTER-VARIABLE-HEAD 'crates/zz-std/src/lib.rs:1: `CAP` is withheld from the listed type `nucleus_store::BTree`, and the path to it is rooted in something the lint cannot read as a type'
  fx
  std 'macro_rules! m { ($($a:tt)*) => { $($a)* :: CAP } }
pub fn k() -> usize { m!(x) }'
  allow nucleus_store::BTree
  refused B6-NAME-AFTER-REPETITION 'crates/zz-std/src/lib.rs:1: `CAP` is withheld from the listed type `nucleus_store::BTree`, and the path to it is rooted in something the lint cannot read as a type'
  fx
  std 'macro_rules! m { ($($a:tt)*) => { $($a)* :: CAP } }
pub fn k() -> usize { m!(nucleus_store::BTree) }'
  allow nucleus_store::BTree
  refused B6-PIECES-LISTED-ROOT 'crates/zz-std/src/lib.rs:1: `CAP` is withheld from the listed type `nucleus_store::BTree`, and the path to it is rooted in something the lint cannot read as a type'
  # Its gate's MYB: an item's name a macro passes, after a segment the lint
  # cannot see through, written in a rule.
  fx
  std 'pub trait Same { type Me; }
impl<A> Same for A { type Me = A; }
macro_rules! c { ($f:ident) => { <nucleus_store::BTree as Same>::Me::$f } }
pub fn k() -> usize { c!(CAP) }'
  allow nucleus_store::BTree
  refused B6-THROUGH-PROJECTION-VARIABLE 'crates/zz-std/src/lib.rs:3: `Me::$…` steps through a type the lint cannot see into an item whose name a macro passes'
  # The gate's N14, in a form rustc accepts: a `macro_rules!` macro is not at
  # the crate's root until it is re-exported (as the gate wrote it, E0432).
  fx
  std 'macro_rules! call { ($x:expr, $m:ident) => { $x.$m() } }
pub(crate) use call;
use crate::{call as cc};
pub fn k() -> u64 { let t = nucleus_store::BTree::new(); cc!(t, root_page) }'
  allow nucleus_store::BTree nucleus_store::BTree::new
  refused B6-RENAME-IN-GROUP 'crates/zz-std/src/lib.rs:3: `use call as cc;` renames a macro the crate defines'

  # A sibling standard-tier crate: its files are read too. An alias or a
  # re-export of the listed type there is the listed type's name here (its
  # gate's N1 and N1b), and a macro it exports is judged by its rules (N2 and
  # N3).
  fx
  sibling zz-a 'pub use nucleus_store::BTree as Tree;'
  std 'pub fn k() -> usize {
    zz_a::Tree::CAP
}' 'zz-a = { path = "../zz-a" }'
  allow nucleus_store::BTree
  refused B6-SIBLING-REEXPORT 'crates/zz-std/src/lib.rs:2: `BTree::CAP` is `nucleus_store::BTree::CAP`'
  fx
  sibling zz-a 'pub type Tree = nucleus_store::BTree;'
  std 'pub fn k() -> usize {
    zz_a::Tree::CAP
}' 'zz-a = { path = "../zz-a" }'
  allow nucleus_store::BTree
  refused B6-SIBLING-ALIAS 'crates/zz-std/src/lib.rs:2: `BTree::CAP` is `nucleus_store::BTree::CAP`'
  fx
  sibling zz-a '#[macro_export]
macro_rules! call {
    ($x:expr, $m:ident) => {
        $x.$m()
    };
}'
  std 'pub fn k() -> u64 {
    let t = nucleus_store::BTree::new();
    zz_a::call!(t, root_page)
}' 'zz-a = { path = "../zz-a" }'
  allow nucleus_store::BTree nucleus_store::BTree::new
  refused B6-SIBLING-MACRO-METHOD 'crates/zz-std/src/lib.rs:3: macro `call!` is given `root_page`'
  fx
  sibling zz-a '#[macro_export]
macro_rules! go {
    () => {
        Self::CAP
    };
}'
  std 'pub trait Ext {
    fn c() -> usize;
}
impl Ext for nucleus_store::BTree {
    fn c() -> usize {
        zz_a::go!()
    }
}' 'zz-a = { path = "../zz-a" }'
  allow nucleus_store::BTree
  refused B6-SIBLING-MACRO-SELF 'crates/zz-std/src/lib.rs:6: macro `go!` is invoked inside an impl for the listed type `nucleus_store::BTree`'
  # A sibling's own declared type is a head the lint can vouch for.
  fx
  sibling zz-a 'pub struct Other;
impl Other {
    pub const CAP: usize = 3;
}'
  std 'pub fn k() -> usize {
    zz_a::Other::CAP
}' 'zz-a = { path = "../zz-a" }'
  allow nucleus_store::BTree
  clean B6-CONTROL-SIBLING-OWN-TYPE


  # The fourth gate's routes (its G and M probes), each compiling and clean
  # before its rule was written. Rule H: a generic parameter binds its name in
  # the type namespace and shadows whatever the name is elsewhere, so every
  # generic parameter name is one the lint can never prove. The binders:
  # `fn`, `impl`, `trait`, `struct`, `enum`, `union`, `type` and an associated
  # type (`for<…>` binds lifetimes only on stable, and a function pointer
  # has no generic parameters: neither is a binder of the type namespace).
  # A parameter written as a macro variable proves the crate's
  # names none. Rule M: in an invocation at the crate's level a `$` exempts
  # nothing (a `!` exempts no name either: the fifth gate's routes below).
  # Then the gate's other fixtures
  # that compile and were refused already (its G3 and G6, M1, M2 and M5, T1
  # and T2), kept so that each stays refused.
  fx
  std '#![allow(non_camel_case_types)]
fn g<std: IntoIterator<Item = nucleus_store::BTree>>() -> usize {
    std::Item::CAP
}
pub fn k() -> usize {
    g::<Option<nucleus_store::BTree>>()
}
'
  allow nucleus_store::BTree
  refused B6-HEAD-GENERIC-PARAM-STD 'crates/zz-std/src/lib.rs:3: `CAP` is withheld from the listed type `nucleus_store::BTree`, and the path to it is `std::Item::CAP`: its segment `std`'
  fx
  std '#![allow(non_camel_case_types)]
use std::thread;
pub fn t() -> thread::Builder {
    thread::Builder::new()
}
fn g<thread: IntoIterator<Item = nucleus_store::BTree>>() -> usize {
    thread::Item::CAP
}
pub fn k() -> usize {
    g::<Option<nucleus_store::BTree>>()
}
'
  allow nucleus_store::BTree nucleus_store::BTree::new
  refused B6-HEAD-GENERIC-PARAM-FOREIGN-NAME 'crates/zz-std/src/lib.rs:7: `CAP` is withheld from the listed type `nucleus_store::BTree`, and the path to it is `thread::Item::CAP`: its segment `thread`'
  fx
  std '#![allow(non_camel_case_types)]
fn g<core: IntoIterator<Item = nucleus_store::BTree>>() -> core::Item {
    core::Item::open(3)
}
pub fn k() -> nucleus_store::BTree {
    g::<Option<nucleus_store::BTree>>()
}
'
  allow nucleus_store::BTree
  refused B6-HEAD-GENERIC-PARAM-CORE 'crates/zz-std/src/lib.rs:3: `open` is withheld from the listed type `nucleus_store::BTree`, and the path to it is `core::Item::open`: its segment `core`'
  fx
  std 'pub struct Item;
fn g<Vec: IntoIterator<Item = nucleus_store::BTree>>() -> usize {
    Vec::Item::CAP
}
pub fn k() -> usize {
    g::<Option<nucleus_store::BTree>>()
}
'
  allow nucleus_store::BTree
  refused B6-HEAD-GENERIC-PARAM-PRELUDE 'crates/zz-std/src/lib.rs:3: `CAP` is withheld from the listed type `nucleus_store::BTree`, and the path to it is `Vec::Item::CAP`: its segment `Vec`'
  fx
  std 'pub struct Item;
pub struct Holder;
fn g<Holder: IntoIterator<Item = nucleus_store::BTree>>() -> nucleus_store::BTree {
    Holder::Item::open(2)
}
pub fn k() -> nucleus_store::BTree {
    g::<Option<nucleus_store::BTree>>()
}
'
  allow nucleus_store::BTree
  refused B6-HEAD-GENERIC-PARAM-DECLARED 'crates/zz-std/src/lib.rs:4: `open` is withheld from the listed type `nucleus_store::BTree`, and the path to it is `Holder::Item::open`: its segment `Holder`'
  fx
  std '#![allow(non_camel_case_types)]
pub struct W<alloc>(pub alloc);
impl<alloc: IntoIterator<Item = nucleus_store::BTree>> W<alloc> {
    pub fn c(&self) -> usize {
        alloc::Item::CAP
    }
}
pub fn k() -> usize {
    W(Some(nucleus_store::BTree::new())).c()
}
'
  allow nucleus_store::BTree nucleus_store::BTree::new
  refused B6-HEAD-GENERIC-PARAM-IN-IMPL 'crates/zz-std/src/lib.rs:5: `CAP` is withheld from the listed type `nucleus_store::BTree`, and the path to it is `alloc::Item::CAP`: its segment `alloc`'
  fx
  std 'pub trait Tr {
    fn c() -> usize;
}
impl<alloc: IntoIterator<Item = nucleus_store::BTree>> Tr for alloc {
    fn c() -> usize {
        alloc::Item::CAP
    }
}
pub fn k() -> usize {
    <Option<nucleus_store::BTree> as Tr>::c()
}
'
  allow nucleus_store::BTree
  refused B6-HEAD-GENERIC-PARAM-IMPL-ONLY 'crates/zz-std/src/lib.rs:6: `CAP` is withheld from the listed type `nucleus_store::BTree`, and the path to it is `alloc::Item::CAP`: its segment `alloc`'
  fx
  std 'pub trait Tr<Vec: IntoIterator<Item = nucleus_store::BTree>> {
    fn c() -> usize {
        Vec::Item::CAP
    }
}
impl<X: IntoIterator<Item = nucleus_store::BTree>> Tr<X> for X {}
pub fn k() -> usize {
    <Option<nucleus_store::BTree> as Tr<Option<nucleus_store::BTree>>>::c()
}
'
  allow nucleus_store::BTree
  refused B6-HEAD-GENERIC-PARAM-TRAIT 'crates/zz-std/src/lib.rs:3: `CAP` is withheld from the listed type `nucleus_store::BTree`, and the path to it is `Vec::Item::CAP`: its segment `Vec`'
  fx
  std 'pub struct Item;
macro_rules! a {
    ($p:ident) => {
        fn f<$p: IntoIterator<Item = nucleus_store::BTree>>() -> usize {
            Vec::Item::CAP
        }
    };
}
a!(Vec);
pub fn k() -> usize {
    f::<Option<nucleus_store::BTree>>()
}
'
  allow nucleus_store::BTree
  refused B6-HEAD-GENERIC-PARAM-BY-MACRO 'crates/zz-std/src/lib.rs:5: `CAP` is withheld from the listed type `nucleus_store::BTree`, and the path to it is `Vec::Item::CAP`: its segment `Vec` is not one the lint can vouch for, because a crate the lint reads binds a name to a type through a macro variable'
  fx
  std 'pub struct Item;
impl Item {
    pub const CAP: usize = 1;
}
pub struct S<Item>(pub Item);
pub fn k() -> usize {
    Item::CAP
}
'
  allow nucleus_store::BTree
  refused B6-HEAD-GENERIC-PARAM-STRUCT 'crates/zz-std/src/lib.rs:7: `CAP` is withheld from the listed type `nucleus_store::BTree`, and the path to it is `Item::CAP`: its segment `Item`'
  fx
  std 'pub struct Item;
impl Item {
    pub const CAP: usize = 1;
}
pub enum E<Item> {
    V(Item),
}
pub fn k() -> usize {
    Item::CAP
}
'
  allow nucleus_store::BTree
  refused B6-HEAD-GENERIC-PARAM-ENUM 'crates/zz-std/src/lib.rs:9: `CAP` is withheld from the listed type `nucleus_store::BTree`, and the path to it is `Item::CAP`: its segment `Item`'
  fx
  std 'pub struct Item;
impl Item {
    pub const CAP: usize = 1;
}
pub union U<Item: Copy> {
    v: Item,
}
pub fn k() -> usize {
    Item::CAP
}
'
  allow nucleus_store::BTree
  refused B6-HEAD-GENERIC-PARAM-UNION 'crates/zz-std/src/lib.rs:9: `CAP` is withheld from the listed type `nucleus_store::BTree`, and the path to it is `Item::CAP`: its segment `Item`'
  fx
  std 'pub struct Item;
impl Item {
    pub const CAP: usize = 1;
}
pub type A<Item> = Vec<Item>;
pub fn k() -> usize {
    Item::CAP
}
'
  allow nucleus_store::BTree
  refused B6-HEAD-GENERIC-PARAM-TYPE 'crates/zz-std/src/lib.rs:7: `CAP` is withheld from the listed type `nucleus_store::BTree`, and the path to it is `Item::CAP`: its segment `Item`'
  fx
  std 'pub struct Item;
impl Item {
    pub const CAP: usize = 1;
}
pub trait Tr {
    type G<Item>;
}
pub fn k() -> usize {
    Item::CAP
}
'
  allow nucleus_store::BTree
  refused B6-HEAD-GENERIC-PARAM-GAT 'crates/zz-std/src/lib.rs:9: `CAP` is withheld from the listed type `nucleus_store::BTree`, and the path to it is `Item::CAP`: its segment `Item`'
  fx
  std 'pub struct Item;
impl Item {
    pub const CAP: usize = 1;
}
pub fn k() -> usize {
    Item::CAP
}
'
  allow nucleus_store::BTree
  clean B6-CONTROL-GENERIC-PARAM-UNUSED
  fx
  std 'pub fn s(x: &'"'"'static std::sync::Once) -> &'"'"'static str {
    ""
}
pub fn k() -> std::sync::Once {
    std::sync::Once::new()
}
'
  allow nucleus_store::BTree
  clean B6-CONTROL-STATIC-LIFETIME

  # The fifth gate's routes, each compiling and clean before its fix (its
  # H1, H5, H2, H4b, H3b, M7 and M8; its H3, H4 and M9 were refused already
  # and stay so). Rule H: an attribute on a parameter, an item whose name
  # is a macro variable (its list is then written in a rule, and the flag
  # is set), and a `>` inside a bracket of a const parameter's default.
  # Rule M: the `!` exemption is dropped (a crate macro's matcher sees a
  # nested call as tokens), and `$name` is exempt only where the rule's
  # matcher binds it.
  fx
  std '#![allow(non_camel_case_types)]
fn g<#[cfg(all())] std: IntoIterator<Item = nucleus_store::BTree>>() -> usize {
    std::Item::CAP
}
pub fn k() -> usize {
    g::<Option<nucleus_store::BTree>>()
}
'
  allow nucleus_store::BTree
  refused B6-HEAD-GENERIC-PARAM-ATTRIBUTE 'crates/zz-std/src/lib.rs:3: `CAP` is withheld from the listed type `nucleus_store::BTree`, and the path to it is `std::Item::CAP`: its segment `std` is not one the lint can vouch for'
  fx
  std '#![allow(non_camel_case_types)]
pub struct W<T>(pub T);
impl<#[cfg(all())] alloc: IntoIterator<Item = nucleus_store::BTree>> W<alloc> {
    pub fn c(&self) -> usize {
        alloc::Item::CAP
    }
}
pub fn k() -> usize {
    W(Some(nucleus_store::BTree::new())).c()
}
'
  allow nucleus_store::BTree nucleus_store::BTree::new
  refused B6-HEAD-GENERIC-PARAM-ATTRIBUTE-IN-IMPL 'crates/zz-std/src/lib.rs:5: `CAP` is withheld from the listed type `nucleus_store::BTree`, and the path to it is `alloc::Item::CAP`: its segment `alloc` is not one the lint can vouch for'
  fx
  std '#![allow(non_camel_case_types)]
macro_rules! mk { ($n:ident) => { fn $n<std: IntoIterator<Item = nucleus_store::BTree>>() -> usize { std::Item::CAP } } }
mk!(g);
pub fn k() -> usize {
    g::<Option<nucleus_store::BTree>>()
}
'
  allow nucleus_store::BTree
  refused B6-HEAD-GENERIC-PARAM-ITEM-BY-MACRO 'crates/zz-std/src/lib.rs:2: `CAP` is withheld from the listed type `nucleus_store::BTree`, and the path to it is `std::Item::CAP`: its segment `std` is not one the lint can vouch for, because a crate the lint reads binds a name to a type through a macro variable'
  fx
  std 'pub struct Item;
macro_rules! mk { ($n:ident) => { pub trait $n<Vec: IntoIterator<Item = nucleus_store::BTree>> { fn c() -> usize { Vec::Item::CAP } } } }
mk!(Tr);
impl<X: IntoIterator<Item = nucleus_store::BTree>> Tr<X> for X {}
pub fn k() -> usize {
    <Option<nucleus_store::BTree> as Tr<Option<nucleus_store::BTree>>>::c()
}
'
  allow nucleus_store::BTree
  refused B6-HEAD-GENERIC-PARAM-TRAIT-BY-MACRO 'crates/zz-std/src/lib.rs:2: `CAP` is withheld from the listed type `nucleus_store::BTree`, and the path to it is `Vec::Item::CAP`: its segment `Vec` is not one the lint can vouch for, because a crate the lint reads binds a name to a type through a macro variable'
  fx
  std 'macro_rules! mk { ($n:ident) => { pub trait $n<Vec: IntoIterator<Item = nucleus_store::BTree>> { fn c() -> usize { Vec::Item::CAP } } } }
mk!(Tr);
impl<X: IntoIterator<Item = nucleus_store::BTree>> Tr<X> for X {}
pub fn k() -> usize {
    <Option<nucleus_store::BTree> as Tr<Option<nucleus_store::BTree>>>::c()
}
'
  allow nucleus_store::BTree
  refused B6-HEAD-GENERIC-PARAM-TRAIT-BY-MACRO-UNDECLARED 'crates/zz-std/src/lib.rs:1: `CAP` is withheld from the listed type `nucleus_store::BTree`, and the path to it is `Vec::Item::CAP`: its segment `Vec` is not one the lint can vouch for, because a crate the lint reads binds a name to a type through a macro variable'
  fx
  std '#![allow(non_camel_case_types)]
pub struct Item;
pub trait Tr<const N: bool = { 1 > 2 }, Vec: IntoIterator<Item = nucleus_store::BTree> = Option<nucleus_store::BTree>> { fn c() -> usize { Vec::Item::CAP } }
impl Tr for u8 {}
pub fn k() -> usize {
    <u8 as Tr>::c()
}
'
  allow nucleus_store::BTree
  refused B6-HEAD-GENERIC-PARAM-BRACKETED-DEFAULT 'crates/zz-std/src/lib.rs:3: `CAP` is withheld from the listed type `nucleus_store::BTree`, and the path to it is `Vec::Item::CAP`: its segment `Vec` is not one the lint can vouch for'
  fx
  std '#![allow(non_camel_case_types)]
pub trait Tr<const N: bool = { 1 > 2 }, Vec: IntoIterator<Item = nucleus_store::BTree> = Option<nucleus_store::BTree>> { fn c() -> usize { Vec::Item::CAP } }
impl Tr for u8 {}
pub fn k() -> usize {
    <u8 as Tr>::c()
}
'
  allow nucleus_store::BTree
  refused B6-HEAD-GENERIC-PARAM-BRACKETED-DEFAULT-UNDECLARED 'crates/zz-std/src/lib.rs:2: `CAP` is withheld from the listed type `nucleus_store::BTree`, and the path to it is `Vec::Item::CAP`: its segment `Vec` is not one the lint can vouch for'
  fx
  std 'macro_rules! call { ($x:expr, $m:ident !()) => { $x.$m() } }
pub fn k() -> u64 { let t = nucleus_store::BTree::new(); call!(t, root_page!()) }
'
  allow nucleus_store::BTree nucleus_store::BTree::new
  refused B6-NESTED-CALL-NAME-GIVEN 'crates/zz-std/src/lib.rs:2: macro `call!` is given `root_page`, a name withheld from the listed type `nucleus_store::BTree`'
  fx
  std 'macro_rules! call { ($x:expr, $d:tt $m:ident) => { $x.$m() } }
macro_rules! outer { ($e:expr) => { call!($e, $root_page) } }
pub fn k() -> u64 { let t = nucleus_store::BTree::new(); outer!(t) }
'
  allow nucleus_store::BTree nucleus_store::BTree::new
  refused B6-UNBOUND-VARIABLE-IN-RULE 'crates/zz-std/src/lib.rs:2: macro `call!` is given `root_page`, a name withheld from the listed type `nucleus_store::BTree`'
  fx
  std 'macro_rules! cap { ($m:ident ! []) => { nucleus_store::BTree::$m } }
pub fn k() -> usize {
    cap!(CAP![])
}
'
  allow nucleus_store::BTree
  refused B6-NESTED-CALL-NAME-LISTED-ROOT 'crates/zz-std/src/lib.rs:3: macro `cap!` is given `CAP`, a name withheld from the listed type `nucleus_store::BTree`'
  fx
  std 'pub fn g<T: Clone>(x: &T) -> T {
    x.clone()
}
pub fn k() -> nucleus_store::BTree {
    nucleus_store::BTree::new()
}
'
  allow nucleus_store::BTree nucleus_store::BTree::new
  clean B6-CONTROL-GENERIC-OK

  # The sixth gate's finding in fix 5's reader, each compiling: the names a
  # rule's matcher binds were read from the macro's first rule for every rule.
  # Its P5 (M8 behind a padding rule: refused), its P3 (a second rule whose
  # matcher binds the name: clean) and its P4 (a two-rule macro that ends the
  # file: clean, and no panic).
  fx
  std 'macro_rules! call { ($x:expr, $d:tt $m:ident) => { $x.$m() } }
macro_rules! outer { (a b c d e) => { () }; ($e:expr) => { call!($e, $root_page) } }
pub fn k() -> u64 { let t = nucleus_store::BTree::new(); outer!(t) }
'
  allow nucleus_store::BTree nucleus_store::BTree::new
  refused B6-UNBOUND-VARIABLE-BEHIND-PADDING-RULE 'crates/zz-std/src/lib.rs:2: macro `call!` is given `root_page`, a name withheld from the listed type `nucleus_store::BTree`'
  fx
  std 'macro_rules! ignore { ($x:ident) => { () } }
macro_rules! outer { () => { () }; ($root_page:ident) => { ignore!($root_page) } }
pub fn k() { outer!(y) }
'
  allow nucleus_store::BTree nucleus_store::BTree::new
  clean B6-CONTROL-BOUND-IN-SECOND-RULE
  fx
  std 'pub fn k() {}
macro_rules! ignore { ($x:ident) => { () } }
macro_rules! z { (aaaaa bbbbb ccccc ddddd eeeee fffff ggggg hhhhh) => { ignore!(a) }; ($q:ident) => { ignore!($q) } }
'
  clean B6-CONTROL-MACRO-RULES-AT-END-OF-FILE

  fx
  std 'macro_rules! call {
    ($x:expr, $m:ident !) => {
        $x.$m()
    };
}
pub fn k() -> u64 {
    let t = nucleus_store::BTree::new();
    call!(t, root_page!)
}
'
  allow nucleus_store::BTree nucleus_store::BTree::new
  refused B6-NAME-THEN-BANG-IN-MACRO 'crates/zz-std/src/lib.rs:8: macro `call!` is given `root_page`, a name withheld from the listed type `nucleus_store::BTree`, and its rules are the crate'"'"'s own'
  fx
  std 'macro_rules! call {
    ($x:expr, $d:tt $m:ident) => {
        $x.$m()
    };
}
pub fn k() -> u64 {
    let t = nucleus_store::BTree::new();
    call!(t, $ root_page)
}
'
  allow nucleus_store::BTree nucleus_store::BTree::new
  refused B6-DOLLAR-THEN-NAME-IN-MACRO 'crates/zz-std/src/lib.rs:8: macro `call!` is given `root_page`, a name withheld from the listed type `nucleus_store::BTree`, and its rules are the crate'"'"'s own'
  fx
  std 'macro_rules! mk {
    ($n:ident) => {
        pub type $n<A> = A;
    };
}
mk!(Z);
pub mod m {
    pub const CAP: usize = 2;
}
pub use m::CAP;
pub fn k() -> usize {
    crate::CAP
}
'
  allow nucleus_store::BTree
  refused B6-NAME-BOUND-BY-MACRO-CRATE-ROOT 'crates/zz-std/src/lib.rs:12: `CAP` is withheld from the listed type `nucleus_store::BTree`, and the path to it is `crate::CAP`: its segment `crate` is not one the lint can vouch for, because a crate the lint reads binds a name to a type through a macro variable'
  fx
  std 'macro_rules! open { () => { 1 } }
pub fn k() -> u64 {
    let _t = nucleus_store::BTree::new();
    open!()
}
'
  allow nucleus_store::BTree nucleus_store::BTree::new
  clean B6-CONTROL-MACRO-NAMED-LIKE-ITEM
  fx
  std '#![allow(non_camel_case_types)]
fn g<core: IntoIterator<Item = nucleus_store::BTree>>() -> u64 {
    let t = core::Item::open(3);
    t.root_page()
}
pub fn k() -> u64 {
    g::<Option<nucleus_store::BTree>>()
}
'
  allow nucleus_store::BTree
  refused B6-HEAD-GENERIC-PARAM-CORE-METHOD 'crates/zz-std/src/lib.rs:4: method `root_page` of the listed type `nucleus_store::BTree`'
  fx
  std 'mod std {
    pub use nucleus_store::BTree as Item;
}
pub fn k() -> usize {
    std::Item::CAP
}
'
  allow nucleus_store::BTree
  refused B6-MOD-NAMED-STD-REEXPORT 'crates/zz-std/src/lib.rs:5: `BTree::CAP` is `nucleus_store::BTree::CAP`'
  fx
  std 'macro_rules! outer { ($d:tt) => { macro_rules! inner { ($d x:expr, $d m:ident) => { $d x.$d m() } } } }
outer!($);
pub fn k() -> u64 {
    let t = nucleus_store::BTree::new();
    inner!(t, root_page)
}
'
  allow nucleus_store::BTree nucleus_store::BTree::new
  refused B6-MACRO-MADE-MACRO-NAME-GIVEN 'crates/zz-std/src/lib.rs:5: macro `inner!` is given `root_page`'
  fx
  std 'macro_rules! call { ($x:expr, $m:ident) => { $x.$m() } }
macro_rules! id { ($($t:tt)*) => { $($t)* } }
pub fn k() -> u64 {
    let t = nucleus_store::BTree::new();
    id!(call!(t, root_page))
}
'
  allow nucleus_store::BTree nucleus_store::BTree::new
  refused B6-CRATE-MACRO-INSIDE-CRATE-WRAPPER 'crates/zz-std/src/lib.rs:5: macro `call!` is given `root_page`'
  fx
  std 'macro_rules! cap { ($m:ident !) => { nucleus_store::BTree::$m } }
pub fn k() -> usize {
    cap!(CAP!)
}
'
  allow nucleus_store::BTree
  refused B6-NAME-THEN-BANG-LISTED-ROOT 'crates/zz-std/src/lib.rs:3: macro `cap!` is given `CAP`'
  fx
  std 'macro_rules! cap { ($t:ty) => { { fn g<std: IntoIterator<Item = $t>>() -> usize { std::Item::CAP } g::<Option<$t>>() } } }
pub fn k() -> usize {
    cap!(nucleus_store::BTree)
}
'
  allow nucleus_store::BTree
  refused B6-LISTED-NAME-IN-MACRO-GENERIC-RULE 'crates/zz-std/src/lib.rs:3: `BTree` is a name for the listed type `nucleus_store::BTree`, handed to a macro as an argument'
  fx
  std 'pub trait Same {
    type Me;
}
impl<A> Same for A {
    type Me = A;
}
macro_rules! cap { ($t:ty) => { <$t as Same>::Me::CAP } }
pub fn k() -> usize {
    cap!(nucleus_store::BTree)
}
'
  allow nucleus_store::BTree
  refused B6-LISTED-NAME-IN-MACRO-PROJECTION-RULE 'crates/zz-std/src/lib.rs:9: `BTree` is a name for the listed type `nucleus_store::BTree`, handed to a macro as an argument'

  # Rule H's own audit, after its cases passed: a name bound to a type through
  # a macro variable (`type $x`, `use … as $x` in a rule) is no proven head,
  # whatever else vouches for that name by name: a declaration that never
  # expands, a same-named type in another module, the prelude. Each compiled
  # and passed the lint clean before the rule was written, the listed type
  # reached through a generic parameter's associated type inside the
  # turbofish. So a crate that binds a name by macro proves none of its names
  # (the cost: its own type's withheld name is refused too); a macro that
  # binds no name by a variable leaves every head proven.
  fx
  std 'macro_rules! dead {
    () => {
        pub struct Id;
    };
}
macro_rules! mk {
    ($n:ident) => {
        pub type $n<A> = A;
    };
}
mk!(Id);
pub trait Same {
    type Me;
}
impl<A> Same for A {
    type Me = A;
}
fn g<T: Same<Me = nucleus_store::BTree>>() -> usize {
    Id::<T::Me>::CAP
}
pub fn k() -> usize {
    g::<nucleus_store::BTree>()
}
'
  allow nucleus_store::BTree
  refused B6-HEAD-NAME-BOUND-BY-MACRO 'crates/zz-std/src/lib.rs:19: `CAP` follows `>::` and is withheld from the listed type `nucleus_store::BTree`'
  fx
  std 'pub mod s {
    pub struct Id;
}
macro_rules! mk {
    ($n:ident) => {
        pub type $n<A> = A;
    };
}
mk!(Id);
pub trait Same {
    type Me;
}
impl<A> Same for A {
    type Me = A;
}
fn g<T: Same<Me = nucleus_store::BTree>>() -> usize {
    Id::<T::Me>::CAP
}
pub fn k() -> usize {
    g::<nucleus_store::BTree>()
}
'
  allow nucleus_store::BTree
  refused B6-HEAD-NAME-BOUND-BY-MACRO-SAME-NAME 'crates/zz-std/src/lib.rs:17: `CAP` follows `>::` and is withheld from the listed type `nucleus_store::BTree`'
  fx
  std 'macro_rules! mk {
    ($n:ident) => {
        pub type $n<A> = A;
    };
}
mk!(Vec);
pub trait Same {
    type Me;
}
impl<A> Same for A {
    type Me = A;
}
fn g<T: Same<Me = nucleus_store::BTree>>() -> usize {
    Vec::<T::Me>::CAP
}
pub fn k() -> usize {
    g::<nucleus_store::BTree>()
}
'
  allow nucleus_store::BTree
  refused B6-HEAD-PRELUDE-SHADOWED-BY-MACRO 'crates/zz-std/src/lib.rs:14: `CAP` follows `>::` and is withheld from the listed type `nucleus_store::BTree`'
  fx
  std 'pub mod s {
    pub struct Id;
}
macro_rules! mk {
    ($n:ident) => {
        pub type $n<A> = A;
    };
}
mk!(Id);
pub trait Ext {
    fn c() -> usize;
}
impl Ext for Id<nucleus_store::BTree> {
    fn c() -> usize {
        Self::CAP
    }
}
'
  allow nucleus_store::BTree
  refused B6-SELF-RESOLVED-BY-NAME-BOUND-BY-MACRO 'crates/zz-std/src/lib.rs:15: `Self::CAP`: `Self` is the self type of an impl whose head the lint cannot vouch for'
  # The same under a crate root's own name (`mk!(std)`), as an impl's self type:
  # not resolved.
  fx
  std 'macro_rules! mk {
    ($n:ident) => {
        pub type $n<A> = A;
    };
}
mk!(std);
pub trait Ext {
    fn c() -> usize;
}
impl Ext for std<nucleus_store::BTree> {
    fn c() -> usize {
        Self::CAP
    }
}
'
  allow nucleus_store::BTree
  refused B6-SELF-RESOLVED-BY-NAME-BOUND-BY-MACRO-ROOT 'crates/zz-std/src/lib.rs:12: `Self::CAP`: `Self` is the self type of an impl whose head the lint cannot vouch for'
  fx
  std 'pub type self_id<A> = A;
pub mod s {
    pub struct Id;
}
macro_rules! mk {
    ($n:ident) => {
        pub use crate::self_id as $n;
    };
}
mk!(Id);
pub trait Same {
    type Me;
}
impl<A> Same for A {
    type Me = A;
}
fn g<T: Same<Me = nucleus_store::BTree>>() -> usize {
    Id::<T::Me>::CAP
}
pub fn k() -> usize {
    g::<nucleus_store::BTree>()
}
'
  allow nucleus_store::BTree
  refused B6-HEAD-USE-AS-BY-MACRO 'crates/zz-std/src/lib.rs:18: `CAP` follows `>::` and is withheld from the listed type `nucleus_store::BTree`'
  fx
  std 'macro_rules! mk {
    ($n:ident) => {
        pub type $n<A> = A;
    };
}
mk!(Z);
pub struct Own;
impl Own {
    pub const CAP: usize = 1;
}
pub fn k() -> usize {
    Own::CAP
}
'
  allow nucleus_store::BTree
  refused B6-NAME-BOUND-BY-MACRO-COST 'crates/zz-std/src/lib.rs:12: `CAP` is withheld from the listed type `nucleus_store::BTree`, and the path to it is `Own::CAP`: its segment `Own` is not one the lint can vouch for, because a crate the lint reads binds a name to a type through a macro variable'
  # In such a crate nothing is proven, a path rooted in `std` included:
  # `std::sync::Once::new()` is refused while `new` is withheld (the cost).
  fx
  std 'macro_rules! mk {
    ($n:ident) => {
        pub type $n<A> = A;
    };
}
mk!(Z);
pub fn k() -> std::sync::Once {
    std::sync::Once::new()
}
'
  allow nucleus_store::BTree
  refused B6-NAME-BOUND-BY-MACRO-COST-STD-ROOT 'crates/zz-std/src/lib.rs:8: `new` is withheld from the listed type `nucleus_store::BTree`, and the path to it is `std::sync::Once::new`: its segment `std` is not one the lint can vouch for, because a crate the lint reads binds a name to a type through a macro variable'
  fx
  std 'macro_rules! q {
    () => {
        pub struct Q2;
    };
}
q!();
impl Q2 {
    pub const CAP: usize = 1;
}
pub fn k() -> usize {
    Q2::CAP
}
'
  allow nucleus_store::BTree
  clean B6-CONTROL-MACRO-BINDS-NO-NAME

  # The projection written without brackets: a path rooted at the listed type
  # goes on past a segment the lint cannot see, which may be the type itself
  # (`type Me = Self;`). Every withheld name further along it is refused.
  fx
  std 'pub trait Same {
    type Me;
}
impl<A> Same for A {
    type Me = A;
}
use nucleus_store::BTree;
pub fn k(t: &BTree) -> u64 {
    <BTree as Same>::Me::root_page(&t)
}'
  allow nucleus_store::BTree
  refused B6-THROUGH-PROJECTION 'crates/zz-std/src/lib.rs:9: `root_page` is withheld from the listed type `nucleus_store::BTree`, and the path to it goes through `Me`'
  refused B6-THROUGH-PROJECTION-ONCE 'crates/zz-std/src/lib.rs:9: `root_page` is withheld from the listed type `nucleus_store::BTree`, and the path to it goes through `Me`' 'api-surface: 2 violation(s)'
  fx
  std 'pub trait Same {
    type Me;
}
impl<A> Same for A {
    type Me = A;
}
use nucleus_store::BTree;
pub fn k() -> usize {
    <<BTree as Same>::Me as Same>::Me::CAP
}'
  allow nucleus_store::BTree
  refused B6-THROUGH-TWO-PROJECTIONS 'crates/zz-std/src/lib.rs:9: `CAP` is withheld from the listed type `nucleus_store::BTree`, and the path to it goes through `Me`'
  fx
  std 'pub trait Same {
    type Me;
}
impl<A> Same for A {
    type Me = A;
}
pub fn k(t: &nucleus_store::BTree) -> u64 {
    nucleus_store::BTree::Me::root_page(&t)
}'
  allow nucleus_store::BTree
  refused B6-THROUGH-FULL-PATH 'crates/zz-std/src/lib.rs:8: `root_page` is withheld from the listed type `nucleus_store::BTree`, and the path to it goes through `Me`'
  fx
  std 'pub trait Same {
    type Me;
}
impl<A> Same for A {
    type Me = A;
}
use nucleus_store::BTree;
pub fn k(t: &BTree) -> u64 {
    <BTree as Same>::Me::root_page(&t)
}'
  allow nucleus_store::BTree nucleus_store::BTree::root_page
  clean B6-CONTROL-THROUGH-LISTED

  # A macro of the crate reached by a path, under its own name, is judged by
  # that name: only a rename hides it.
  fx
  std 'macro_rules! go {
    () => {
        Self::CAP
    };
}
pub(crate) use go;
mod n {
    pub(crate) use crate::go;
}
pub trait Ext {
    fn k() -> usize;
}
impl Ext for nucleus_store::BTree {
    fn k() -> usize {
        n::go!()
    }
}'
  allow nucleus_store::BTree
  refused B6-MACRO-BY-PATH 'crates/zz-std/src/lib.rs:15: macro `go!` is invoked inside an impl for the listed type `nucleus_store::BTree`, and its body reaches'
  # A macro of the crate is not renamed by `use`: the lint follows a macro's
  # rules by its name, and under another name it would read as one of the
  # toolchain's, with no rules to judge.
  fx
  std 'macro_rules! go {
    () => {
        Self::CAP
    };
}
use go as gg;
pub trait Ext {
    fn k() -> usize;
}
impl Ext for nucleus_store::BTree {
    fn k() -> usize {
        gg!()
    }
}'
  allow nucleus_store::BTree
  refused B6-MACRO-RENAMED-SELF 'crates/zz-std/src/lib.rs:6: `use go as gg;` renames a macro the crate defines'
  fx
  std 'macro_rules! call {
    ($x:expr, $m:ident) => {
        $x.$m()
    };
}
use call as cc;
pub fn k() -> u64 {
    let t = nucleus_store::BTree::new();
    cc!(t, root_page)
}'
  allow nucleus_store::BTree nucleus_store::BTree::new
  refused B6-MACRO-RENAMED-METHOD 'crates/zz-std/src/lib.rs:6: `use call as cc;` renames a macro the crate defines'
  fx
  std 'mod m {
    macro_rules! call {
        ($x:expr, $m:ident) => {
            $x.$m()
        };
    }
    pub(crate) use call as cc;
}
pub fn k() -> u64 {
    let t = nucleus_store::BTree::new();
    m::cc!(t, root_page)
}'
  allow nucleus_store::BTree nucleus_store::BTree::new
  refused B6-MACRO-RENAMED-IN-MODULE 'crates/zz-std/src/lib.rs:7: `use call as cc;` renames a macro the crate defines'
  # A rename of a rename: each `use` is refused, so the second name is
  # never left reading as one of the toolchain's.
  fx
  std 'macro_rules! call {
    ($x:expr, $m:ident) => {
        $x.$m()
    };
}
use call as cc;
use cc as dd;
pub fn k() -> u64 {
    let t = nucleus_store::BTree::new();
    dd!(t, root_page)
}'
  allow nucleus_store::BTree nucleus_store::BTree::new
  refused B6-MACRO-RENAMED-AGAIN 'crates/zz-std/src/lib.rs:7: `use cc as dd;` renames a macro the crate defines'
  # A rename through a macro: a name a macro passes, or a path a macro passes.
  fx
  std 'macro_rules! go {
    () => {
        Self::CAP
    };
}
pub trait Ext {
    fn k() -> usize;
}
impl Ext for nucleus_store::BTree {
    fn k() -> usize {
        macro_rules! imp {
            ($n:ident) => {
                use go as $n;
            };
        }
        imp!(gg);
        gg!()
    }
}'
  allow nucleus_store::BTree
  refused B6-MACRO-RENAMED-BY-VARIABLE 'crates/zz-std/src/lib.rs:13: `use go as $…;` binds a macro the crate defines to a name a macro passes'
  fx
  std 'macro_rules! imp {
    ($p:path) => {
        pub use $p as re;
    };
}
imp!(core::fmt::Debug);
pub fn k() -> usize {
    1
}'
  refused B6-RENAME-BY-VARIABLE-PATH '`use $… as re;` renames whatever path a macro passes'
  # Free: a macro of the toolchain renamed; a type of the crate renamed; a
  # macro imported under the name it was defined with.
  fx
  std 'use std::mem::swap as sw;
mod m {
    pub struct Thing;
}
use m::Thing as T2;
macro_rules! go {
    () => {
        1
    };
}
pub(crate) use go;
mod n {
    pub(super) use crate::go;
}
pub fn k(a: &mut u8, b: &mut u8) -> Option<T2> {
    sw(a, b);
    let _ = go!();
    let _ = n::go!();
    None
}'
  clean B6-CONTROL-RENAMES

  # `Self` handed on with pieces a macro passes: refused at the invocation.
  fx
  std 'macro_rules! j {
    ($c:tt, $f:ident) => {
        Self $c $f
    };
}
pub trait Ext {
    fn go() -> usize;
}
impl Ext for nucleus_store::BTree {
    fn go() -> usize {
        j!(::, CAP)
    }
}'
  allow nucleus_store::BTree
  refused B6-SELF-HANDED-ON 'crates/zz-std/src/lib.rs:11: macro `j!` is invoked inside an impl for the listed type `nucleus_store::BTree`, and its body passes `Self` on in a form the lint cannot follow'
  # The method form is by name, on every receiver in all standard-tier code:
  # a value of a listed type reaches a file that never names it by inference.
  # A definition is not a call: the call is refused once, in each file.
  fx
  std 'pub fn f(t: &nucleus_store::BTree) -> u64 { t.root_page() }'
  file other.rs 'pub struct Thing;
impl Thing {
    pub fn root_page(&self) -> u64 {
        0
    }
}
pub fn g(x: &Thing) -> u64 {
    x.root_page()
}'
  allow nucleus_store::BTree
  st_cases=$((st_cases + 1))
  run_case
  name=B6-RECEIVER-OTHER-FILE
  if [ -n "$st_left" ]; then broken "$name" "$st_left"
  elif [ "$st_rc" -ne 0 ] && grep -qF 'crates/zz-std/src/lib.rs:1: method `root_page` of the listed type `nucleus_store::BTree` is not in the API allowlist' <<<"$st_out" &&
    grep -qF 'crates/zz-std/src/other.rs:8: method `root_page` of the listed type `nucleus_store::BTree` is not in the API allowlist' <<<"$st_out" &&
    [ "$(grep -c 'method `root_page`' <<<"$st_out")" -eq 2 ]; then ok "$name"
  else bad "$name" "wanted the call in each file refused once: 2 violations"; fi
  # The type is named in one file; the value is inferred in another.
  fx
  std 'mod a;
pub fn k() -> u64 { a::mk().root_page() }'
  file a.rs 'pub fn mk() -> nucleus_store::BTree { nucleus_store::BTree::new() }'
  allow nucleus_store::BTree nucleus_store::BTree::new
  refused B6-RECEIVER-FAR-FILE 'crates/zz-std/src/lib.rs:2: method `root_page` of the listed type `nucleus_store::BTree` is not in the API allowlist' 'crates/zz-std/src/a.rs:'
  allow nucleus_store::BTree::root_page
  clean B6-RECEIVER-FAR-FILE-LISTED
  fx
  std 'pub fn f<E: nucleus_env::Env>(e: &E) -> u8 { nucleus_env::Env::read(e) }'
  allow nucleus_env::Env
  clean B6-CONTROL-TRAIT

  # The script's own failure paths.
  fx
  std 'pub fn k() -> usize { 0 }' 'this is not a manifest'
  refused METADATA-FAILS 'api-surface: cargo metadata failed on '
  fx
  mkdir -p "$st_case/crates/zz-empty/src"
  printf 'pub fn k() -> usize { 0 }\n' >"$st_case/crates/zz-empty/src/lib.rs"
  refused MANIFEST-MISSING 'api-surface: crates/zz-empty/Cargo.toml is missing'
  st_cases=$((st_cases + 1))
  name=GATE-WIRING
  st_out="scripts/gate.sh:"
  if grep -qxF 'step api-surface-selftest bash scripts/check-api-surface.sh --self-test' "$real/scripts/gate.sh" &&
    grep -qxF 'step api-surface bash scripts/check-api-surface.sh' "$real/scripts/gate.sh"; then ok "$name"; else bad "$name" "lacks one of its two api-surface step lines"; fi
  echo "api-surface: self-test: $st_cases case(s), $st_fails failed"
  [ "$st_fails" -eq 0 ]
}

case "${1:-}" in
  --self-test) self_test ;;
  '') lint "$real" ;;
  *) echo "usage: check-api-surface.sh [--self-test]" >&2; exit 2 ;;
esac
