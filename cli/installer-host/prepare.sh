#!/bin/sh
# Prepare a remote Docker build context from the canonical installer.
set -eu
host_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
mkdir -p "$host_dir/dist"
tmp=$(mktemp "$host_dir/dist/.install.XXXXXX")
trap 'rm -f "$tmp"' EXIT
sh "$host_dir/../scripts/render-installer.sh" > "$tmp"
chmod 644 "$tmp"
mv -f "$tmp" "$host_dir/dist/install.sh"
echo "Prepared get.neutron.build/install.sh with the pinned Ed25519 and ML-DSA-65 release keys"
