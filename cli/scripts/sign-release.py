#!/usr/bin/env python3
"""Sign the canonical CLI manifest using an OpenSSL Ed25519 private PEM."""
import argparse
import base64
import hashlib
import os
from pathlib import Path
import re
import subprocess

MANIFEST = "neutron-manifest-v1.txt"
SPKI_PREFIX = bytes.fromhex("302a300506032b6570032100")
PLATFORMS = {(system, arch) for system in ("linux", "darwin", "windows")
             for arch in ("amd64", "arm64")}


def valid_version(version):
    match = re.fullmatch(
        r"([0-9]+)\.([0-9]+)\.([0-9]+)"
        r"(?:-([A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*))?"
        r"(?:\+[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*)?", version
    )
    if not match:
        return False
    identifiers = (*match.group(1, 2, 3), *(match[4] or "").split("."))
    return all(
        not identifier.isdigit() or (
            (len(identifier) == 1 or not identifier.startswith("0"))
            and len(identifier) <= 20
            and int(identifier) <= (1 << 64) - 1
        )
        for identifier in identifiers
    )


def sign(directory, version, private_key, public_key):
    if not valid_version(version):
        raise ValueError("invalid release version")
    key = subprocess.check_output(["openssl", "pkey", "-in", str(private_key),
                                   "-pubout", "-outform", "DER"])
    if (len(key) != len(SPKI_PREFIX) + 32 or not key.startswith(SPKI_PREFIX)
            or base64.b64encode(key[len(SPKI_PREFIX):]).decode() != public_key):
        raise ValueError("private signing key does not match the pinned Ed25519 public key")
    platforms = {
        f"neutron_{version}_{system}_{arch}.{'zip' if system == 'windows' else 'tar.gz'}":
        (system, arch) for system, arch in PLATFORMS
    }
    files = sorted(path for path in directory.iterdir()
                   if path.name in platforms or path.name in {"checksums.txt", "install.sh"})
    if not any(path.name in platforms for path in files):
        raise ValueError("no CLI archives found")
    lines = ["neutron-cli-release-v1"]
    for path in files:
        system, arch = platforms.get(path.name, ("-", "-"))
        size = path.stat().st_size
        if not 0 < size <= 256 << 20:
            raise ValueError(f"artifact has an invalid size: {path.name}")
        digest = hashlib.sha256()
        with path.open("rb") as handle:
            for chunk in iter(lambda: handle.read(1 << 20), b""):
                digest.update(chunk)
        lines.append(f"{version} {system} {arch} {path.name} {size} {digest.hexdigest()}")
    manifest = directory / MANIFEST
    manifest.write_bytes(("\n".join(lines) + "\n").encode("ascii"))
    subprocess.run(["openssl", "pkeyutl", "-sign", "-rawin", "-inkey", str(private_key),
                    "-in", str(manifest), "-out", str(manifest) + ".sig"], check=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("version")
    parser.add_argument("directory", type=Path)
    parser.add_argument("private_key", type=Path)
    args = parser.parse_args()
    sign(args.directory, args.version, args.private_key, os.environ["NEUTRON_RELEASE_PUBLIC_KEY"])
