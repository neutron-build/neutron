#!/bin/sh
# Bake the build-time release pin into the installer served to users.
set -eu
key=${NEUTRON_RELEASE_PUBLIC_KEY:-}
if ! printf '%s\n' "$key" | grep -Eq '^[A-Za-z0-9+/]{42}[AEIMQUYcgkosw048]=$'; then
    echo "Set NEUTRON_RELEASE_PUBLIC_KEY to the base64 raw Ed25519 public key" >&2
    exit 1
fi
root=$(CDPATH= cd -- "$(dirname -- "$0")/../.." && pwd)
# The base64 alphabet excludes the sed delimiter.
sed "s|^release_public_key=''$|release_public_key='$key'|" "$root/scripts/install.sh"
