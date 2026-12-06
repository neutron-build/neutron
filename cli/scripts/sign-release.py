#!/usr/bin/env python3
"""Sign the canonical CLI manifest: Ed25519 (OpenSSL private PEM) plus an
ML-DSA-65 co-signature (FIPS 204 seed file, see cli/scripts/mldsa65).

Releases from 0.5.2 on are dual-signed and need both keys. The ML-DSA-65
signature is written to neutron-manifest-v1.txt.mldsa65.sig over the same
manifest bytes, so Ed25519-only verifiers (v0.5.1) keep working."""
import argparse
import base64
import hashlib
import os
from pathlib import Path
import re
import subprocess

MANIFEST = "neutron-manifest-v1.txt"
SPKI_PREFIX = bytes.fromhex("302a300506032b6570032100")
DUAL_SIGNATURE_FLOOR = (0, 5, 2)
CLI_DIR = Path(__file__).resolve().parents[1]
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


def requires_dual_signature(version):
    return tuple(int(part) for part in re.match(r"([0-9]+)\.([0-9]+)\.([0-9]+)", version).groups()) >= DUAL_SIGNATURE_FLOOR


def mldsa65(*args):
    tool = os.environ.get("NEUTRON_MLDSA65_TOOL")
    command = [tool] if tool else ["go", "run", "./scripts/mldsa65"]
    return subprocess.run([*command, *map(str, args)], cwd=CLI_DIR, check=True,
                          stdout=subprocess.PIPE, text=True).stdout.strip()


def sign(directory, version, private_key, public_key, mldsa_key=None, mldsa_public_key=None):
    if not valid_version(version):
        raise ValueError("invalid release version")
    if mldsa_key is None and requires_dual_signature(version):
        raise ValueError("releases from 0.5.2 on require the ML-DSA-65 signing key")
    if mldsa_key is not None and mldsa65("pub", Path(mldsa_key).resolve()) != mldsa_public_key:
        raise ValueError("ML-DSA-65 signing key does not match the pinned ML-DSA-65 public key")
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
    if mldsa_key is not None:
        signature = Path(str(manifest) + ".mldsa65.sig").resolve()
        mldsa65("sign", Path(mldsa_key).resolve(), manifest.resolve(), signature)
        mldsa65("verify", mldsa_public_key, manifest.resolve(), signature)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("version")
    parser.add_argument("directory", type=Path)
    parser.add_argument("private_key", type=Path)
    parser.add_argument("--mldsa-key", type=Path,
                        help="ML-DSA-65 seed file; NEUTRON_RELEASE_MLDSA_PUBLIC_KEY must pin its public key")
    args = parser.parse_args()
    try:
        sign(args.directory, args.version, args.private_key, os.environ["NEUTRON_RELEASE_PUBLIC_KEY"],
             args.mldsa_key, os.environ.get("NEUTRON_RELEASE_MLDSA_PUBLIC_KEY", ""))
    except ValueError as error:
        raise SystemExit(str(error))
