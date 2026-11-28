#!/usr/bin/env bash
# One-time preparation for composite-stack: build the pinned
# app-glue client image (card NB-1 Work 6, systems/compositeclient).
#
# Build-time fetch only: pip installs from the hashed requirements
# inside the image build; no network at test time.
set -euo pipefail
. "${NB_HARNESS}/lib/nb-lib.sh"

mkdir -p "${NB_OUT:?}"
nb-podman build -t nbench-compclient:local \
  "${NB_HARNESS:?}/systems/compositeclient" > "${NB_OUT:?}/prepare.log" 2>&1
