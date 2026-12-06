#!/bin/sh
# Neutron CLI installer. Usage: curl -fsSL https://get.neutron.build | sh
# NEUTRON_VERSION pins a release; NEUTRON_INSTALL_DIR defaults to ~/.local/bin.
# Releases from 0.5.2 on are dual-signed (Ed25519 + ML-DSA-65). The Ed25519
# signature is always verified. The ML-DSA-65 signature is verified whenever
# OpenSSL supports ML-DSA-65 (OpenSSL 3.5+); with an older OpenSSL the
# installer says so and relies on Ed25519, unless NEUTRON_REQUIRE_MLDSA=1,
# which makes the ML-DSA-65 check mandatory.
set -eu
export LC_ALL=C
# render-installer.sh provisions these pins at build time.
release_public_key=''
release_mldsa_public_key=''

fail() { echo "neutron: ${phase:-}$*" >&2; exit 1; }
REPO=neutron-build/neutron
INSTALL_DIR=${NEUTRON_INSTALL_DIR:-"$HOME/.local/bin"}
case "$(uname -s)" in
    Darwin) os=darwin ;;
    Linux) os=linux ;;
    MINGW*|MSYS*|CYGWIN*) fail "Windows is supported through WSL; run this installer inside its Linux shell" ;;
    *) fail "supported operating systems: macOS and Linux (Windows through WSL)" ;;
esac
case "$(uname -m)" in
    x86_64|amd64) arch=amd64 ;;
    arm64|aarch64) arch=arm64 ;;
    *) fail "supported architectures: x86_64 and arm64" ;;
esac
if command -v sha256sum >/dev/null 2>&1; then
    hash_tool=sha256sum
elif command -v shasum >/dev/null 2>&1; then
    hash_tool=shasum
else
    fail "SHA-256 verification requires sha256sum or shasum; nothing was installed"
fi
command -v openssl >/dev/null 2>&1 || fail "Ed25519 verification requires OpenSSL with pkeyutl Ed25519 support"
[ -n "$release_public_key" ] || fail "installer release verification key is not provisioned"
[ -n "$release_mldsa_public_key" ] || fail "installer ML-DSA-65 release verification key is not provisioned"
command -v python3 >/dev/null 2>&1 || fail "release validation requires Python 3"
task_tmp=$(mktemp -d)
staged=
trap 'rm -rf "$task_tmp"; if [ -n "$staged" ]; then rm -f "$staged"; fi' EXIT
trap 'exit 1' HUP INT TERM

validate_url() {
    case "$1" in
        https://api.github.com/*|https://api.github.com:443/*|https://github.com/*|https://github.com:443/*|https://objects.githubusercontent.com/*|https://objects.githubusercontent.com:443/*|https://release-assets.githubusercontent.com/*|https://release-assets.githubusercontent.com:443/*) ;;
        *) fail "untrusted release download destination" ;;
    esac
}

download() {
    url=$1
    output=$2
    limit=$3
    file_limit=$limit
    if [ "$#" -eq 4 ]; then
        set -- --dump-header "$4"
        # Give the header file room even when the remaining body budget is small.
        if [ "$file_limit" -lt 131072 ]; then file_limit=131072; fi
    else
        set --
    fi
    hops=0
    while [ "$hops" -lt 10 ]; do
        validate_url "$url"
        # Curl's file limit handles modern versions. The file-size resource
        # limit also bounds writes when older curl receives a chunked body.
        response=$(
            ulimit -f "$(( (file_limit + 511) / 512 ))" || exit 1
            curl -q --globoff "$@" --proto '=https' --tlsv1.2 -fsS --max-time 180 \
                --max-filesize "$limit" -w '%{http_code} %{redirect_url}' -o "$output" -- "$url"
        ) || fail "release download failed"
        case "$response" in
            '200 ') break ;;
            301\ *|302\ *|303\ *|307\ *|308\ *) url=${response#* } ;;
            *) fail "unexpected HTTP status downloading release data" ;;
        esac
        hops=$((hops + 1))
    done
    [ "$hops" -lt 10 ] || fail "too many release redirects"
    bytes=$(wc -c < "$output")
    [ "$bytes" -le "$limit" ] || fail "release download exceeds its size limit"
}

cat > "$task_tmp/validate.py" <<'PYTHON'
import fcntl
import gzip
import json
import os
from pathlib import Path
import re
import sys


VERSION = re.compile(
    r"([0-9]+)\.([0-9]+)\.([0-9]+)"
    r"(?:-([A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*))?"
    r"(?:\+[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*)?"
)
LINK = re.compile(r'^<([^<>\s]+)>[ \t]*;[ \t]*rel="([a-z]+)"[ \t]*(,|$)', re.ASCII)
MAX_BINARY = 128 << 20


def parse_version(version):
    match = VERSION.fullmatch(version)
    if not match:
        return None
    core = match.group(1, 2, 3)
    prerelease = match[4]
    for identifier in (*core, *(prerelease or "").split(".")):
        if identifier.isdigit() and (
            (len(identifier) > 1 and identifier.startswith("0"))
            or len(identifier) > 20
            or int(identifier) > (1 << 64) - 1
        ):
            return None
    return tuple(map(int, core)), prerelease


def next_page(headers):
    # Curl can include a proxy CONNECT or informational response before the
    # final HTTP response. Only use Link fields from the final response.
    final = headers.rstrip().split("\n\n")[-1]
    next_url = ""
    for line in final.splitlines():
        name, _, value = line.partition(":")
        if name.lower() != "link":
            continue
        while value.strip():
            value = value.strip()
            match = LINK.match(value)
            if not match:
                raise ValueError("invalid release pagination Link")
            if match[2] == "next":
                if next_url:
                    raise ValueError("multiple next release pages")
                next_url = match[1]
            value = value[match.end():]
    return next_url


def discover(releases_path, headers_path, best):
    releases = json.loads(Path(releases_path).read_bytes())
    if not isinstance(releases, list):
        raise ValueError("expected a JSON array of releases")
    highest = parse_version(best)[0] if best else None
    for release in releases:
        if not isinstance(release, dict):
            raise ValueError("expected a JSON release object")
        tag = release.get("tag_name", "")
        draft = release.get("draft", False)
        prerelease = release.get("prerelease", False)
        if not isinstance(tag, str) or type(draft) is not bool or type(prerelease) is not bool:
            raise ValueError("invalid release fields")
        if draft or prerelease or not tag.startswith("cli/v"):
            continue
        candidate = parse_version(tag[5:])
        if candidate and candidate[1] is None and (highest is None or candidate[0] > highest):
            highest, best = candidate[0], tag[5:]
    print(best)
    print(next_page(Path(headers_path).read_text(encoding="latin-1")))


def octal(field):
    if not re.fullmatch(rb" *[0-7]+[\x00 ]*", field):
        raise ValueError("invalid tar numeric field")
    return int(field.rstrip(b"\0 "), 8)


def extract(archive, staged):
    with gzip.open(archive, "rb") as source:
        header = source.read(512)
        if len(header) != 512 or header[:100] != b"neutron".ljust(100, b"\0"):
            raise ValueError("expected a single neutron tar entry")
        if header[156:157] not in (b"0", b"\0") or any(header[157:257]):
            raise ValueError("tar entry must be a regular file")
        if header[257:265] not in (b"ustar\x0000", bytes(8)) or any(header[345:]):
            raise ValueError("invalid POSIX tar header")
        checksum = sum(header[:148]) + 8 * 32 + sum(header[156:])
        if octal(header[148:156]) != checksum:
            raise ValueError("invalid tar header checksum")
        for start, end in ((100, 108), (108, 116), (116, 124), (136, 148)):
            octal(header[start:end])
        size = octal(header[124:136])
        if not 0 < size <= MAX_BINARY:
            raise ValueError("executable exceeds the extraction limit or is empty")
        with open(staged, "wb") as output:
            remaining = size
            while remaining:
                chunk = source.read(min(remaining, 1 << 16))
                if not chunk:
                    raise ValueError("truncated executable")
                output.write(chunk)
                remaining -= len(chunk)
        # Require the end marker and consume the gzip trailer. Any extra
        # entries, nonzero padding or excessive zero padding fail validation.
        padding = 0
        minimum = (-size % 512) + 1024
        while True:
            chunk = source.read(1 << 16)
            if not chunk:
                break
            padding += len(chunk)
            if chunk.strip(b"\0") or 512 + size + padding > MAX_BINARY + (1 << 20):
                raise ValueError("unexpected data after tar executable")
        if padding < minimum or (padding - minimum) % 512:
            raise ValueError("truncated tar end marker or padding")


def install(staged, dest):
    # Resolve only the parent directory via realpath (without abspath collapsing
    # symlink/.. components first) so locking and replacement use one stable path,
    # and reject symlink or directory destinations under lock.
    dest_dir = os.path.realpath(os.path.dirname(dest) or ".")
    target = os.path.join(dest_dir, os.path.basename(dest))
    lock_path = target + ".update.lock"
    fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        if os.path.islink(target):
            raise ValueError("install destination must not be a symlink")
        if os.path.isdir(target):
            raise ValueError("install destination is a directory")
        os.chmod(staged, 0o755)
        with open(staged, "rb") as handle:
            os.fsync(handle.fileno())
        os.replace(staged, target)
    finally:
        os.close(fd)


try:
    command, *args = sys.argv[1:]
    if command == "discover":
        discover(*args)
    elif command == "extract":
        extract(*args)
    elif command == "install":
        install(*args)
    elif command == "dual":
        # Releases from 0.5.2 on (including their prereleases) are dual-signed.
        parsed = parse_version(args[0])
        sys.exit(0 if parsed is None or parsed[0] >= (0, 5, 2) else 1)
    elif parse_version(args[0]) is None:
        raise ValueError("no valid CLI release version")
except (OSError, ValueError, EOFError) as error:
    sys.exit(str(error))
PYTHON

version=${NEUTRON_VERSION:-}
if [ -z "$version" ]; then
    phase='incomplete release discovery: '
    next="https://api.github.com/repos/$REPO/releases?per_page=30"
    pages=0
    remaining=16777216
    while [ -n "$next" ]; do
        validate_url "$next"
        [ "$pages" -lt 20 ] && [ "$remaining" -gt 0 ] || fail "pagination limit exceeded"
        download "$next" "$task_tmp/releases" "$remaining" "$task_tmp/headers"
        python3 -I "$task_tmp/validate.py" discover "$task_tmp/releases" "$task_tmp/headers" "$version" \
            > "$task_tmp/discovery" || fail "invalid release listing or pagination Link"
        { IFS= read -r version; IFS= read -r next; } < "$task_tmp/discovery"
        pages=$((pages + 1))
        remaining=$((remaining - bytes))
    done
    phase=
fi
python3 -I "$task_tmp/validate.py" version "$version" || fail "no valid CLI release version"
archive=neutron_${version}_${os}_${arch}.tar.gz
base=https://github.com/$REPO/releases/download/cli/v$version
manifest=neutron-manifest-v1.txt
download "$base/$manifest" "$task_tmp/manifest" 1048576
download "$base/$manifest.sig" "$task_tmp/signature" 64
[ "$(wc -c < "$task_tmp/signature" | awk '{print $1}')" = 64 ] || fail "invalid release signature size"
# DER SubjectPublicKeyInfo prefix for a raw 32-byte Ed25519 key.
{
    printf '\060\052\060\005\006\003\053\145\160\003\041\000'
    printf '%s' "$release_public_key" | openssl base64 -d -A
} > "$task_tmp/key.der" || fail "cannot decode the pinned Ed25519 key"
openssl pkeyutl -verify -pubin -keyform DER -inkey "$task_tmp/key.der" -rawin \
    -in "$task_tmp/manifest" -sigfile "$task_tmp/signature" >/dev/null 2>&1 ||
    fail "invalid release manifest signature or OpenSSL lacks Ed25519 verification support"
if python3 -I "$task_tmp/validate.py" dual "$version"; then
    download "$base/$manifest.mldsa65.sig" "$task_tmp/mldsa-signature" 3309
    [ "$(wc -c < "$task_tmp/mldsa-signature" | awk '{print $1}')" = 3309 ] ||
        fail "invalid release ML-DSA-65 signature size"
    # DER SubjectPublicKeyInfo prefix for a raw 1952-byte ML-DSA-65 key.
    {
        printf '\060\202\007\262\060\013\006\011\140\206\110\001\145\003\004\003\022\003\202\007\241\000'
        printf '%s' "$release_mldsa_public_key" | openssl base64 -d -A
    } > "$task_tmp/mldsa-key.der" || fail "cannot decode the pinned ML-DSA-65 key"
    if openssl pkey -pubin -inform DER -in "$task_tmp/mldsa-key.der" -noout >/dev/null 2>&1; then
        openssl pkeyutl -verify -pubin -keyform DER -inkey "$task_tmp/mldsa-key.der" -rawin \
            -in "$task_tmp/manifest" -sigfile "$task_tmp/mldsa-signature" >/dev/null 2>&1 ||
            fail "invalid release manifest ML-DSA-65 signature"
    elif [ "${NEUTRON_REQUIRE_MLDSA:-}" = 1 ]; then
        fail "NEUTRON_REQUIRE_MLDSA=1 needs OpenSSL 3.5 or newer with ML-DSA-65; nothing was installed"
    else
        echo "neutron: note: this OpenSSL cannot verify ML-DSA-65; installing on the verified Ed25519 signature (set NEUTRON_REQUIRE_MLDSA=1 to refuse)" >&2
    fi
fi

# Reconstruct canonical bytes, including the mandatory final LF. Validate
# every row and select exactly the current platform and artifact name.
awk -v version="$version" -v archive="$archive" -v selected="$task_tmp/selected" '
    NR == 1 {
        if ($0 != "neutron-cli-release-v1") exit 1
        print
        next
    }
    {
        if (NF != 6 || $1 != version || $0 != $1 " " $2 " " $3 " " $4 " " $5 " " $6 ||
            $4 <= previous || $5 !~ /^[1-9][0-9]*$/ || $5 > 268435456 ||
            length($6) != 64 || $6 ~ /[^0-9a-f]/) exit 1
        previous = $4
        if ($2 == "-" && $3 == "-") {
            if ($4 != "checksums.txt" && $4 != "install.sh") exit 1
        } else {
            if ($2 !~ /^(linux|darwin|windows)$/ || $3 !~ /^(amd64|arm64)$/) exit 1
            ext = $2 == "windows" ? ".zip" : ".tar.gz"
            if ($4 != "neutron_" version "_" $2 "_" $3 ext) exit 1
            if ($4 == archive) print $5, $6 > selected
        }
        print
    }
' "$task_tmp/manifest" > "$task_tmp/canonical" &&
cmp -s "$task_tmp/manifest" "$task_tmp/canonical" &&
[ -s "$task_tmp/selected" ] || fail "invalid signed release manifest or missing platform"
read -r size expected < "$task_tmp/selected"

download "$base/$archive" "$task_tmp/archive" "$size"
[ "$bytes" -eq "$size" ] || fail "archive size does not match signed manifest"
if [ "$hash_tool" = sha256sum ]; then
    actual=$(sha256sum "$task_tmp/archive" | awk '{print $1}')
else
    actual=$(shasum -a 256 "$task_tmp/archive" | awk '{print $1}')
fi
[ "$actual" = "$expected" ] || fail "archive SHA-256 does not match signed manifest"

mkdir -p "$INSTALL_DIR"
staged=$(mktemp "$INSTALL_DIR/.neutron-install.XXXXXX")
python3 -I "$task_tmp/validate.py" extract "$task_tmp/archive" "$staged" || fail "invalid release archive"
[ ! -d "$INSTALL_DIR/neutron" ] || fail "install destination is a directory"
python3 -I "$task_tmp/validate.py" install "$staged" "$INSTALL_DIR/neutron" || fail "cannot install neutron executable"
staged=
printf 'Installed neutron CLI %s to %s/neutron\nRun: neutron version\n' "$version" "$INSTALL_DIR"
