# CLI installer endpoint

`scripts/install.sh` at the repository root is the installer source.
`prepare.sh` renders it with the release's pinned Ed25519 and ML-DSA-65 public keys. Both
macOS and Linux releases support amd64 and arm64. Windows uses the Linux
installer inside WSL. The rendered installer verifies the signed release
manifest and the archive size and SHA-256 before extraction.

Set `NEUTRON_RELEASE_PUBLIC_KEY` and `NEUTRON_RELEASE_MLDSA_PUBLIC_KEY` to the public pins configured for the
release workflow. See [CLI release signing](../README.md#release-signing).

From a clean checkout of the verified release source:

```sh
python3 cli/scripts/test-install.py
python3 cli/scripts/test-installer-host.py # Docker; --engine podman is supported
sh cli/installer-host/prepare.sh
teploy plan --project-dir cli/installer-host --version <release-source-sha>
teploy deploy --project-dir cli/installer-host --version <release-source-sha>
```

The Docker context includes the prepared, ignored `dist/install.sh` through
`.teployignore`. The container serves the same bytes at `/` and `/install.sh`
with `text/plain` and no-cache headers. The public Caddy route must point
`get.neutron.build` at this app. If that host already has a manually configured
static response, inspect the resulting route and replace that old response
with the app route; a successful container health check alone does not prove
the public host uses it. Verify after deployment:

```sh
curl -fsSL https://get.neutron.build -o /tmp/neutron-install.sh
cmp cli/installer-host/dist/install.sh /tmp/neutron-install.sh
NEUTRON_VERSION=<released-cli-version> sh /tmp/neutron-install.sh
neutron version
```

Use a clean consumer install directory for release verification. Deploying
this endpoint is separate from deploying the docs site and publishing CLI
archives; publish and verify the archives first. CLI releases also attach
the rendered `install.sh` and bind its size and SHA-256 in the signed
manifest, so the hosted endpoint can be checked against the tagged release.
Distribute the first signed installer through an independently authenticated
channel for users migrating from v0.5.0.
