#!/bin/sh
# Bake the build-time release pins into the installer served to users.
set -eu
key=${NEUTRON_RELEASE_PUBLIC_KEY:-}
if ! printf '%s\n' "$key" | grep -Eq '^[A-Za-z0-9+/]{42}[AEIMQUYcgkosw048]=$'; then
    echo "Set NEUTRON_RELEASE_PUBLIC_KEY to the base64 raw Ed25519 public key" >&2
    exit 1
fi
pq_key=${NEUTRON_RELEASE_MLDSA_PUBLIC_KEY:-}
# Raw ML-DSA-65 public keys are 1952 bytes: 2604 Base64 characters.
if [ "${#pq_key}" -ne 2604 ] || ! printf '%s\n' "$pq_key" | grep -Eq '^[A-Za-z0-9+/]+[AEIMQUYcgkosw048]=$'; then
    echo "Set NEUTRON_RELEASE_MLDSA_PUBLIC_KEY to the base64 raw ML-DSA-65 public key" >&2
    exit 1
fi
root=$(CDPATH= cd -- "$(dirname -- "$0")/../.." && pwd)
# The base64 alphabet excludes the sed delimiter.
sed -e "s|^release_public_key=''$|release_public_key='$key'|" \
    -e "s|^release_mldsa_public_key=''$|release_mldsa_public_key='$pq_key'|" "$root/scripts/install.sh"
