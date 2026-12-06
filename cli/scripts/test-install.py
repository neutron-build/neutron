#!/usr/bin/env python3
"""Run the POSIX installer against real HTTPS fixtures and Ed25519 + ML-DSA-65 signatures."""
import base64
from contextlib import contextmanager
import fcntl
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import gzip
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
import time
import unittest

ROOT = Path(__file__).resolve().parents[2]
INSTALLER = ROOT / "scripts/install.sh"
MANIFEST = "neutron-manifest-v1.txt"
VERSION = "0.9.1"
PAYLOAD = b"#!/bin/sh\necho neutron cli 0.9.1\n"


def openssl(*args):
    return subprocess.check_output(["openssl", *map(str, args)], stderr=subprocess.DEVNULL)


def openssl_has_mldsa():
    try:
        with tempfile.TemporaryDirectory() as temp:
            openssl("genpkey", "-algorithm", "ML-DSA-65", "-out", Path(temp) / "k.pem")
        return True
    except subprocess.CalledProcessError:
        return False


if not openssl_has_mldsa():
    sys.exit("these tests need OpenSSL 3.5+ with ML-DSA-65")


def generate_key(path):
    openssl("genpkey", "-algorithm", "Ed25519", "-out", path)
    spki = openssl("pkey", "-in", path, "-pubout", "-outform", "DER")
    return base64.b64encode(spki[-32:]).decode()


@contextmanager
def fixture_server(root, files, redirects, links):
    class TLSServer(ThreadingHTTPServer):
        def shutdown_request(self, request):
            try:
                request.unwrap()
            except OSError:
                pass
            super().shutdown_request(request)

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path in redirects:
                self.send_response(302)
                self.send_header("Location", redirects[self.path])
                self.send_header("Content-Length", "0")
                self.end_headers()
            elif self.path in files:
                data = files[self.path]
                self.send_response(200)
                self.send_header("Content-Length", str(len(data)))
                if self.path in links:
                    self.send_header("Link", links[self.path])
                self.end_headers()
                self.wfile.write(data)
            else:
                self.send_error(404)

        def log_message(self, *args):
            pass

    with TLSServer(("127.0.0.1", 0), Handler) as server:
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
        cls.tool = cls.root / "mldsa65"
        subprocess.run(["go", "build", "-o", cls.tool, "./scripts/mldsa65"], cwd=ROOT / "cli", check=True)
        os.environ["NEUTRON_MLDSA65_TOOL"] = str(cls.tool)
        cls.pq_key, cls.pq_other = cls.root / "mldsa.seed", cls.root / "mldsa-other.seed"
        cls.pq_public = subprocess.check_output([cls.tool, "keygen", cls.pq_key], text=True).strip()
        cls.pq_other_public = subprocess.check_output([cls.tool, "keygen", cls.pq_other], text=True).strip()
        openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                "-subj", "/CN=github.com", "-addext",
                "subjectAltName=DNS:github.com,DNS:api.github.com,DNS:release-assets.githubusercontent.com",
                "-out", cls.root / "tls.crt", "-keyout", cls.root / "tls.key")

    def run_case(self, problem=None, system="Linux", machine="x86_64", pinned=True, hash_tool="sha256sum", version=VERSION, pin=None, listing_body=None, hold_lock=False, require_mldsa=False, expect_ok=None, no_mldsa=False):
        with tempfile.TemporaryDirectory(dir=self.root) as temp:
            tmp = Path(temp)
            env = dict(os.environ, NEUTRON_RELEASE_PUBLIC_KEY=self.public,
                       NEUTRON_RELEASE_MLDSA_PUBLIC_KEY=self.pq_public)
            script = tmp / "install.sh"
            script.write_bytes(subprocess.check_output(
                ["sh", ROOT / "cli/scripts/render-installer.sh"], env=env))
            archive = f"neutron_{version}_{system.lower()}_{'arm64' if machine in ('arm64', 'aarch64') else 'amd64'}.tar.gz"
            artifacts = tmp / "assets"
            artifacts.mkdir()
            item = tarfile.TarInfo("../neutron" if problem == "traversal" else "neutron")
            item.mode = 0o755
            item.size = len(PAYLOAD)
            data = PAYLOAD
            if problem in ("symlink", "hardlink"):
                item.type = tarfile.SYMTYPE if problem == "symlink" else tarfile.LNKTYPE
                item.linkname = "somewhere"
                item.size, data = 0, b""
            if problem == "oversized":
                item.size = (128 << 20) + 1
            header = bytearray(item.tobuf(tarfile.USTAR_FORMAT))
            if problem == "malformed":
                header[148] ^= 1
            if problem in ("sparse", "pax", "global pax", "longname", "longlink", "directory", "nul type"):
                header[156] = {"sparse": ord("S"), "pax": ord("x"), "global pax": ord("g"),
                               "longname": ord("L"), "longlink": ord("K"), "directory": ord("5"),
                               "nul type": 0}[problem]
                header[148:156] = b" " * 8
                header[148:156] = f"{sum(header):06o}\0 ".encode()
            raw = bytes(header) + data.ljust(512 if data else 0, b"\0")
            if problem == "multiple entries":
                raw += raw
            if problem != "truncated tar":
                raw += bytes(1024)
            (artifacts / archive).write_bytes(gzip.compress(raw))
            signer = self.other if problem == "wrong key" else self.key
            public = self.other_public if signer == self.other else self.public
            pq_signer = self.pq_other if problem == "wrong mldsa key" else self.pq_key
            pq_public = self.pq_other_public if pq_signer == self.pq_other else self.pq_public
            subprocess.run([sys.executable, ROOT / "cli/scripts/sign-release.py",
                            version, artifacts, signer, "--mldsa-key", pq_signer],
                           env=dict(env, NEUTRON_RELEASE_PUBLIC_KEY=public,
                                    NEUTRON_RELEASE_MLDSA_PUBLIC_KEY=pq_public), check=True)
            path = f"/neutron-build/neutron/releases/download/cli/v{version}/"
            files = {path + entry.name: entry.read_bytes() for entry in artifacts.iterdir()}
            listing = "/repos/neutron-build/neutron/releases"
            first = listing + "?per_page=30"
            second = listing + "?page=2&per_page=30"
            files[first] = json.dumps([
                {"tag_name": "nucleus/v2.0.0"}, {"tag_name": "cli/v0.8.99"},
                {"tag_name": "cli/v9.0.0-rc.1"}, {"tag_name": "cli/v90.0.0", "prerelease": True},
                {"tag_name": "cli/v99.0.0", "draft": True}
            ]).encode()
            files[second] = json.dumps([{"tag_name": f"cli/v{version}"}]).encode()
            links = {first: f'<https://api.github.com{second}>; rel="next"'}
            if problem == "pagination host":
                links[first] = '<https://untrusted.invalid/releases>; rel="next"'
            if problem == "pagination pages":
                links[second] = f'<https://api.github.com{first}>; rel="next"'
            if problem == "pagination bytes":
                files[first] = b"[]" + b" " * ((16 << 20) - 16)
                files[second] = b"[]" + b" " * 16
            if listing_body is not None:
                files[first] = listing_body.encode()
                links.pop(first, None)
            redirects = {path + archive: "https://release-assets.githubusercontent.com/binary"}
            files["/binary"] = files.pop(path + archive)
            if problem == "missing sig":
                del files[path + MANIFEST + ".sig"]
            if problem == "missing mldsa sig":
                del files[path + MANIFEST + ".mldsa65.sig"]
            if problem == "bad mldsa sig":
                sig = bytearray(files[path + MANIFEST + ".mldsa65.sig"])
                sig[100] ^= 1
                files[path + MANIFEST + ".mldsa65.sig"] = bytes(sig)
            if problem == "short mldsa sig":
                files[path + MANIFEST + ".mldsa65.sig"] = files[path + MANIFEST + ".mldsa65.sig"][:-1]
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
                pq_sig = artifacts / (MANIFEST + ".mldsa65.sig")
                subprocess.run([self.tool, "sign", self.pq_key, manifest, pq_sig], check=True)
                files[path + MANIFEST + ".mldsa65.sig"] = pq_sig.read_bytes()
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
            tools = ["awk", "cat", "mktemp", "rm",
                     "mkdir", "chmod", "mv", "wc", "cmp"]
            if problem != "missing openssl":
                tools.append("openssl")
            if hash_tool:
                tools.append(hash_tool)
            os.symlink(sys.executable, commands / "python3")
            for name in tools:
                if name == "openssl" and no_mldsa:
                    # An OpenSSL without ML-DSA-65 (pre-3.5) cannot load the
                    # pinned ML-DSA key; everything else is the real binary.
                    (commands / name).write_text(
                        '#!/bin/sh\nfor a in "$@"; do [ "$a" = -noout ] && exit 1; done\n'
                        f'exec "{shutil.which(name)}" "$@"\n')
                    (commands / name).chmod(0o755)
                    continue
                os.symlink(shutil.which(name), commands / name)
            (commands / "uname").write_text(
                f'#!/bin/sh\ncase "$1" in -s) echo {system};; -m) echo {machine};; esac\n')
            (commands / "uname").chmod(0o755)
            dest = tmp / "install with spaces"
            dest.mkdir()
            symlink_target = tmp / "symlink-target"
            install_dir_env = str(dest)
            if problem == "symlink dest":
                symlink_target.write_bytes(b"real-target")
                os.symlink(symlink_target, dest / "neutron")
            elif problem == "symlink parent dotdot":
                real_root = tmp / "real-root"
                real_sub = real_root / "sub"
                real_sub.mkdir(parents=True)
                (real_root / "neutron").write_bytes(b"old")
                link_sub = tmp / "link-sub"
                os.symlink(real_sub, link_sub)
                dest = real_root
                install_dir_env = f"{link_sub}/.."
            else:
                (dest / "neutron").write_bytes(b"old")
            if require_mldsa:
                env["NEUTRON_REQUIRE_MLDSA"] = "1"
            env.update(PATH=str(commands), NEUTRON_INSTALL_DIR=install_dir_env, NEUTRON_VERSION=pin if pin is not None else (version if pinned else ""))
            # The installed script receives no runtime trust override, even
            # when a different key is present in the environment.
            env["NEUTRON_RELEASE_PUBLIC_KEY"] = self.other_public
            env["NEUTRON_RELEASE_MLDSA_PUBLIC_KEY"] = self.pq_other_public
            with fixture_server(self.root, files, redirects, links) as port:
                mappings = " ".join(
                    f"--connect-to {host}:443:127.0.0.1:{port}" for host in
                    ("github.com", "api.github.com", "release-assets.githubusercontent.com"))
                (commands / "curl").write_text(
                    f'#!/bin/sh\nshift\nexec "{shutil.which("curl")}" -q --noproxy "*" '
                    f'--cacert "{self.root / "tls.crt"}" {mappings} "$@"\n')
                (commands / "curl").chmod(0o755)
                if hold_lock:
                    lock_path = Path(os.path.realpath(dest)) / "neutron.update.lock"
                    lock_fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
                    fcntl.flock(lock_fd, fcntl.LOCK_EX)
                    try:
                        proc = subprocess.Popen(["/bin/sh", script], env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
                        # Wait until install.sh has verified, extracted, and staged
                        # its temp file in dest before asserting lock contention.
                        deadline = time.monotonic() + 10.0
                        staged_seen = False
                        while time.monotonic() < deadline:
                            if any(p.name.startswith(".neutron-install.") for p in dest.iterdir()):
                                staged_seen = True
                                break
                            if proc.poll() is not None:
                                break
                            time.sleep(0.02)
                        self.assertTrue(staged_seen, "installer never reached staged lock step")
                        # Confirm it stays blocked at flock while the lock is held.
                        time.sleep(0.25)
                        self.assertIsNone(proc.poll(), "installer bypassed neutron.update.lock")
                        self.assertEqual((dest / "neutron").read_bytes(), b"old")
                    finally:
                        fcntl.flock(lock_fd, fcntl.LOCK_UN)
                        os.close(lock_fd)
                    stdout, stderr = proc.communicate(timeout=15)
                    result = subprocess.CompletedProcess(proc.args, proc.returncode, stdout, stderr)
                else:
                    result = subprocess.run(["/bin/sh", script], env=env, capture_output=True, text=True, timeout=15)
            success = problem in (None, "nul type", "symlink parent dotdot") and hash_tool and listing_body is None
            if expect_ok is not None:
                success = expect_ok
            if success:
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual((dest / "neutron").read_bytes(), PAYLOAD)
                self.assertTrue((dest / "neutron").stat().st_mode & 0o111)
                expected_entries = {dest / "neutron", dest / "neutron.update.lock"}
                if problem == "symlink parent dotdot":
                    expected_entries.add(dest / "sub")
                    self.assertFalse((tmp / "neutron").exists())
                    self.assertFalse((tmp / "neutron.update.lock").exists())
                self.assertEqual(set(dest.iterdir()), expected_entries)
                self.assertEqual((dest / "neutron.update.lock").stat().st_mode & 0o777, 0o600)
            elif problem == "symlink dest":
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertTrue((dest / "neutron").is_symlink())
                self.assertEqual(symlink_target.read_bytes(), b"real-target")
                self.assertEqual(set(dest.iterdir()), {dest / "neutron", dest / "neutron.update.lock"})
            else:
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertEqual((dest / "neutron").read_bytes(), b"old")
                self.assertEqual(list(dest.iterdir()), [dest / "neutron"])
            return result.stderr

    def test_shell_syntax(self):
        subprocess.run(["sh", "-n", INSTALLER], check=True)

    def test_valid_signed_install(self):
        self.run_case()

    def test_latest_listing_and_shasum(self):
        self.run_case(system="Darwin", machine="arm64", pinned=False, hash_tool="shasum")

    def test_missing_signature(self):
        self.assertIn("release download failed", self.run_case("missing sig"))

    def test_missing_mldsa_signature(self):
        self.assertIn("release download failed", self.run_case("missing mldsa sig"))

    def test_short_mldsa_signature(self):
        self.assertIn("invalid release ML-DSA-65 signature size", self.run_case("short mldsa sig"))

    def test_invalid_mldsa_signature(self):
        for problem in ("bad mldsa sig", "wrong mldsa key"):
            with self.subTest(problem=problem):
                self.assertIn("invalid release manifest ML-DSA-65 signature", self.run_case(problem))
                # Without ML-DSA support the installer relies on Ed25519,
                # says so, and refuses only when ML-DSA is required.
                self.assertIn("cannot verify ML-DSA-65", self.run_case(problem, expect_ok=True, no_mldsa=True))
                self.assertIn("NEUTRON_REQUIRE_MLDSA=1 needs OpenSSL",
                              self.run_case(problem, require_mldsa=True, no_mldsa=True))

    def test_required_mldsa(self):
        self.assertNotIn("cannot verify ML-DSA-65", self.run_case(require_mldsa=True))
        self.assertIn("NEUTRON_REQUIRE_MLDSA=1 needs OpenSSL",
                      self.run_case(require_mldsa=True, expect_ok=False, no_mldsa=True))

    def test_legacy_ed25519_only_release(self):
        # 0.5.1 and older were Ed25519-only; pinning one still installs.
        self.run_case("missing mldsa sig", version="0.5.1", expect_ok=True)

    def test_dual_prerelease_needs_mldsa(self):
        self.assertIn("release download failed", self.run_case("missing mldsa sig", version="0.5.2-rc.1"))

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
        for problem in ("symlink", "hardlink", "traversal", "malformed", "sparse", "pax",
                        "global pax", "longname", "longlink", "directory", "oversized",
                        "multiple entries", "truncated tar"):
            with self.subTest(problem=problem):
                self.assertIn("archive", self.run_case(problem))

    def test_nul_tar_type(self):
        self.run_case("nul type")

    def test_pagination_failures(self):
        for problem, diagnostic in (
            ("pagination host", "untrusted release download destination"),
            ("pagination pages", "pagination limit exceeded"),
            ("pagination bytes", "release download failed"),
        ):
            with self.subTest(problem=problem):
                error = self.run_case(problem, pinned=False)
                self.assertIn("incomplete release discovery", error)
                self.assertIn(diagnostic, error)

    def test_shared_version_vectors(self):
        vectors = json.loads((ROOT / "cli/internal/selfupdate/testdata/release-versions.json").read_text())
        for version in vectors["accepted"]:
            with self.subTest(accepted=version):
                self.run_case(version=version)
        for version in vectors["rejected"]:
            with self.subTest(rejected=version):
                result = subprocess.run(
                    [sys.executable, ROOT / "cli/scripts/sign-release.py", version, self.root, self.key],
                    env=dict(os.environ, NEUTRON_RELEASE_PUBLIC_KEY=self.public),
                    capture_output=True, text=True,
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("invalid release version", result.stderr)
                self.assertIn("no valid CLI release version", self.run_case("bad pin", pin=version))

    def test_unprovisioned_installer(self):
        result = subprocess.run(["sh", INSTALLER], capture_output=True, text=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("key is not provisioned", result.stderr)

    def test_shared_malformed_release_listings(self):
        cases = json.loads((ROOT / "cli/internal/selfupdate/testdata/malformed-releases.json").read_text())
        for case in cases:
            with self.subTest(case=case["name"]):
                error = self.run_case(problem="malformed listing", pinned=False, listing_body=case["body"])
                self.assertIn("incomplete release discovery", error)

    def test_installer_serializes_on_updater_lock(self):
        self.run_case(hold_lock=True)

    def test_symlink_destination_rejected(self):
        self.assertIn("cannot install neutron executable", self.run_case("symlink dest"))

    def test_symlink_parent_dotdot_resolves_consistently(self):
        self.run_case("symlink parent dotdot")


if __name__ == "__main__":
    unittest.main(verbosity=2)
