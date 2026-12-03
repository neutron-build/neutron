#!/usr/bin/env python3
"""Run the POSIX installer against real HTTPS fixtures and Ed25519 signatures."""
import base64
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
import os
from pathlib import Path
import shutil
import ssl
import subprocess
import sys
import tarfile
import tempfile
from threading import Thread
import unittest

ROOT = Path(__file__).resolve().parents[2]
INSTALLER = ROOT / "scripts/install.sh"
MANIFEST = "neutron-manifest-v1.txt"
VERSION = "0.9.1"
PAYLOAD = b"#!/bin/sh\necho neutron cli 0.9.1\n"


def openssl(*args):
    return subprocess.check_output(["openssl", *map(str, args)], stderr=subprocess.DEVNULL)


def generate_key(path):
    openssl("genpkey", "-algorithm", "Ed25519", "-out", path)
    spki = openssl("pkey", "-in", path, "-pubout", "-outform", "DER")
    return base64.b64encode(spki[-32:]).decode()


@contextmanager
def fixture_server(root, files, redirects):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path in redirects:
                self.send_response(302)
                self.send_header("Location", redirects[self.path])
                self.end_headers()
            elif self.path in files:
                data = files[self.path]
                self.send_response(200)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
            else:
                self.send_error(404)

        def log_message(self, *args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(root / "tls.crt", root / "tls.key")
        server.socket = context.wrap_socket(server.socket, server_side=True)
        thread = Thread(target=server.serve_forever, args=(0.01,), daemon=True)
        thread.start()
        try:
            yield server.server_port
        finally:
            server.shutdown()
            thread.join()


class InstallerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        scratch = tempfile.TemporaryDirectory(prefix="neutron-installer-")
        cls.addClassCleanup(scratch.cleanup)
        cls.root = Path(scratch.name)
        cls.key = cls.root / "release.pem"
        cls.other = cls.root / "other.pem"
        cls.public = generate_key(cls.key)
        cls.other_public = generate_key(cls.other)
        openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                "-subj", "/CN=github.com", "-addext",
                "subjectAltName=DNS:github.com,DNS:api.github.com,DNS:release-assets.githubusercontent.com",
                "-out", cls.root / "tls.crt", "-keyout", cls.root / "tls.key")

    def run_case(self, problem=None, system="Linux", machine="x86_64", pinned=True, hash_tool="sha256sum"):
        with tempfile.TemporaryDirectory(dir=self.root) as temp:
            tmp = Path(temp)
            env = dict(os.environ, NEUTRON_RELEASE_PUBLIC_KEY=self.public)
            script = tmp / "install.sh"
            script.write_bytes(subprocess.check_output(
                ["sh", ROOT / "cli/scripts/render-installer.sh"], env=env))
            archive = f"neutron_{VERSION}_{system.lower()}_{'arm64' if machine in ('arm64', 'aarch64') else 'amd64'}.tar.gz"
            artifacts = tmp / "assets"
            artifacts.mkdir()
            with tarfile.open(artifacts / archive, "w:gz") as tar:
                item = tarfile.TarInfo("../neutron" if problem == "traversal" else "neutron")
                item.mode = 0o755
                if problem in ("symlink", "hardlink"):
                    item.type = tarfile.SYMTYPE if problem == "symlink" else tarfile.LNKTYPE
                    item.linkname = "somewhere"
                    tar.addfile(item)
                else:
                    item.size = len(PAYLOAD)
                    tar.addfile(item, io.BytesIO(PAYLOAD))
            signer = self.other if problem == "wrong key" else self.key
            public = self.other_public if signer == self.other else self.public
            subprocess.run([sys.executable, ROOT / "cli/scripts/sign-release.py",
                            VERSION, artifacts, signer],
                           env=dict(env, NEUTRON_RELEASE_PUBLIC_KEY=public), check=True)
            path = f"/neutron-build/neutron/releases/download/cli/v{VERSION}/"
            files = {path + entry.name: entry.read_bytes() for entry in artifacts.iterdir()}
            files["/repos/neutron-build/neutron/releases"] = json.dumps([
                {"tag_name": "nucleus/v2.0.0"}, {"tag_name": "cli/v0.8.99"},
                {"tag_name": "cli/v9.0.0-rc.1"}, {"tag_name": f"cli/v{VERSION}"}
            ]).encode()
            redirects = {path + archive: "https://release-assets.githubusercontent.com/binary"}
            files["/binary"] = files.pop(path + archive)
            if problem == "missing sig":
                del files[path + MANIFEST + ".sig"]
            if problem == "bad sig":
                files[path + MANIFEST + ".sig"] = b"x" * 64
            if problem == "tampered manifest":
                files[path + MANIFEST] += b"\n"
            if problem == "noncanonical":
                manifest = artifacts / MANIFEST
                manifest.write_bytes(manifest.read_bytes().rstrip(b"\n"))
                files[path + MANIFEST] = manifest.read_bytes()
                sig = artifacts / (MANIFEST + ".sig")
                openssl("pkeyutl", "-sign", "-rawin", "-inkey", self.key,
                        "-in", manifest, "-out", sig)
                files[path + MANIFEST + ".sig"] = sig.read_bytes()
            if problem == "tampered archive":
                files["/binary"] = b"x" + files["/binary"][1:]
            if problem == "wrong size":
                files["/binary"] = files["/binary"][:-1]
            if problem == "disallowed host":
                redirects[path + archive] = "https://untrusted.invalid/binary"
            if problem == "http redirect":
                redirects[path + archive] = "http://release-assets.githubusercontent.com/binary"

            commands = tmp / "bin"
            commands.mkdir()
            tools = ["awk", "grep", "sort", "sed", "mktemp", "rm", "tar", "gzip",
                     "mkdir", "chmod", "mv", "wc", "cmp"]
            if problem != "missing openssl":
                tools.append("openssl")
            if hash_tool:
                tools.append(hash_tool)
            for name in tools:
                os.symlink(shutil.which(name), commands / name)
            (commands / "uname").write_text(
                f'#!/bin/sh\ncase "$1" in -s) echo {system};; -m) echo {machine};; esac\n')
            (commands / "uname").chmod(0o755)
            dest = tmp / "install with spaces"
            dest.mkdir()
            (dest / "neutron").write_bytes(b"old")
            env.update(PATH=str(commands), NEUTRON_INSTALL_DIR=str(dest), NEUTRON_VERSION=VERSION if pinned else "")
            # The installed script receives no runtime trust override, even
            # when a different key is present in the environment.
            env["NEUTRON_RELEASE_PUBLIC_KEY"] = self.other_public
            with fixture_server(self.root, files, redirects) as port:
                mappings = " ".join(
                    f"--connect-to {host}:443:127.0.0.1:{port}" for host in
                    ("github.com", "api.github.com", "release-assets.githubusercontent.com"))
                (commands / "curl").write_text(
                    f'#!/bin/sh\nshift\nexec "{shutil.which("curl")}" -q --noproxy "*" '
                    f'--cacert "{self.root / "tls.crt"}" {mappings} "$@"\n')
                (commands / "curl").chmod(0o755)
                result = subprocess.run(["/bin/sh", script], env=env, capture_output=True, text=True, timeout=15)
            if problem is None and hash_tool:
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual((dest / "neutron").read_bytes(), PAYLOAD)
                self.assertTrue((dest / "neutron").stat().st_mode & 0o111)
            else:
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertEqual((dest / "neutron").read_bytes(), b"old")
            return result.stderr

    def test_shell_syntax(self):
        subprocess.run(["sh", "-n", INSTALLER], check=True)

    def test_valid_signed_install(self):
        self.run_case()

    def test_latest_listing_and_shasum(self):
        self.run_case(system="Darwin", machine="arm64", pinned=False, hash_tool="shasum")

    def test_missing_signature(self):
        self.assertIn("release download failed", self.run_case("missing sig"))

    def test_bad_signature(self):
        self.assertIn("invalid release manifest signature", self.run_case("bad sig"))

    def test_wrong_key(self):
        self.assertIn("invalid release manifest signature", self.run_case("wrong key"))

    def test_tampered_manifest(self):
        self.assertIn("invalid release manifest signature", self.run_case("tampered manifest"))

    def test_signed_noncanonical_manifest(self):
        self.assertIn("invalid signed release manifest", self.run_case("noncanonical"))

    def test_tampered_archive(self):
        self.assertIn("SHA-256 does not match", self.run_case("tampered archive"))

    def test_wrong_archive_size(self):
        self.assertIn("archive size does not match", self.run_case("wrong size"))

    def test_missing_openssl(self):
        self.assertIn("requires OpenSSL", self.run_case("missing openssl"))

    def test_missing_hash_tool(self):
        self.assertIn("SHA-256 verification requires", self.run_case(hash_tool=None))

    def test_redirect_refusals(self):
        for problem in ("http redirect", "disallowed host"):
            with self.subTest(problem=problem):
                self.assertIn("untrusted release download destination", self.run_case(problem))

    def test_archive_refusals(self):
        for problem in ("symlink", "hardlink", "traversal"):
            with self.subTest(problem=problem):
                self.assertIn("archive", self.run_case(problem))

    def test_unprovisioned_installer(self):
        result = subprocess.run(["sh", INSTALLER], capture_output=True, text=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("key is not provisioned", result.stderr)


if __name__ == "__main__":
    unittest.main(verbosity=2)
