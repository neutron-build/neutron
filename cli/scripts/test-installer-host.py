#!/usr/bin/env python3
"""Build and verify the real Caddy installer image locally, without deployment."""
import argparse
import base64
import os
from pathlib import Path
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
import uuid

parser = argparse.ArgumentParser()
parser.add_argument("--engine", default="docker", choices=["docker", "podman"])
args = parser.parse_args()
root = Path(__file__).resolve().parents[2]
host = root / "cli/installer-host"
name = "neutron-installer-test-" + uuid.uuid4().hex[:10]
image = "localhost/" + name + ":test"
engine = args.engine
try:
    with tempfile.TemporaryDirectory() as temp:
        key = Path(temp) / "release.pem"
        subprocess.run(["openssl", "genpkey", "-algorithm", "Ed25519", "-out", key], check=True)
        spki = subprocess.check_output(["openssl", "pkey", "-in", key, "-pubout", "-outform", "DER"])
        pq_pin = subprocess.check_output(["go", "run", "./scripts/mldsa65", "keygen", Path(temp) / "mldsa.seed"],
                                         cwd=root / "cli", text=True).strip()
    pin = base64.b64encode(spki[-32:]).decode()
    env = dict(os.environ, NEUTRON_RELEASE_PUBLIC_KEY=pin, NEUTRON_RELEASE_MLDSA_PUBLIC_KEY=pq_pin)
    subprocess.run(["sh", str(host / "prepare.sh")], check=True, env=env)
    subprocess.run([engine, "build", "-t", image, str(host)], check=True)
    subprocess.run([engine, "run", "-d", "--name", name, "-p", "127.0.0.1::80", image], check=True)
    address = subprocess.check_output([engine, "port", name, "80/tcp"], text=True).strip().splitlines()[0]
    base = "http://" + address
    for attempt in range(30):
        try:
            with urllib.request.urlopen(base + "/", timeout=2) as response:
                body = response.read()
            break
        except (urllib.error.URLError, TimeoutError, ConnectionError):
            time.sleep(0.2)
    else:
        raise RuntimeError("installer container did not become reachable")
    expected = (root / "scripts/install.sh").read_bytes().replace(
        b"release_public_key=''", f"release_public_key='{pin}'".encode(), 1).replace(
        b"release_mldsa_public_key=''", f"release_mldsa_public_key='{pq_pin}'".encode(), 1)
    assert body == expected, "root response differs from canonical installer"
    with urllib.request.urlopen(base + "/install.sh", timeout=2) as response:
        assert response.read() == expected, "install.sh response differs"
        assert response.headers.get_content_type() == "text/plain"
        assert response.headers.get("Cache-Control") == "no-cache"
        assert response.headers.get("X-Content-Type-Options") == "nosniff"
        assert response.headers.get("Strict-Transport-Security") == "max-age=31536000; includeSubDomains"
        assert response.headers.get("Content-Security-Policy", "").startswith("default-src 'none'")
        assert response.headers.get("X-Frame-Options") == "DENY"
        assert response.headers.get("Referrer-Policy") == "no-referrer"
        assert response.headers.get("Server") is None
    try:
        urllib.request.urlopen(base + "/missing", timeout=2)
    except urllib.error.HTTPError as error:
        assert error.code == 404
        assert error.headers.get("Strict-Transport-Security"), "404 must carry HSTS too"
    else:
        raise AssertionError("unknown path must return 404")
    print("PASS: real installer container, both paths exact, required security headers, unknown path 404")
finally:
    subprocess.run([engine, "rm", "-f", name], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    subprocess.run([engine, "rmi", image], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
