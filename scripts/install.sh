#!/bin/sh
# Neutron CLI installer. Usage: curl -fsSL https://get.neutron.build | sh
# NEUTRON_VERSION pins a release; NEUTRON_INSTALL_DIR defaults to ~/.local/bin.
set -eu
export LC_ALL=C
# render-installer.sh provisions this pin at build time.
release_public_key=''

fail() { echo "neutron: $*" >&2; exit 1; }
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
task_tmp=$(mktemp -d)
staged=
trap 'rm -rf "$task_tmp"; if [ -n "$staged" ]; then rm -f "$staged"; fi' EXIT
trap 'exit 1' HUP INT TERM

download() {
    url=$1
    output=$2
    limit=$3
    hops=0
    while [ "$hops" -lt 10 ]; do
        case "$url" in
            https://api.github.com/*|https://github.com/*|https://objects.githubusercontent.com/*|https://release-assets.githubusercontent.com/*) ;;
            *) fail "untrusted release download destination" ;;
        esac
        # Curl's file limit handles modern versions. The file-size resource
        # limit also bounds writes when older curl receives a chunked body.
        response=$(
            ulimit -f "$(( (limit + 511) / 512 ))" || exit 1
            curl -q --proto '=https' --tlsv1.2 -fsS --max-time 180 \
                --max-filesize "$limit" -w '%{http_code} %{redirect_url}' -o "$output" "$url"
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

version=${NEUTRON_VERSION:-}
core_pattern='(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)'
build_pattern='(\+[A-Za-z0-9-]+(\.[A-Za-z0-9-]+)*)?'
if [ -z "$version" ]; then
    download "https://api.github.com/repos/$REPO/releases" "$task_tmp/releases" 16777216
    # The installer defaults to the highest stable candidate. Build metadata
    # has no effect on precedence. Explicit pins may select prereleases.
    version=$(grep -oE '"tag_name"[[:space:]]*:[[:space:]]*"cli/v[^"]+"' "$task_tmp/releases" |
        sed -E 's/.*"cli\/v([^"]+)"/\1/' |
        grep -E "^$core_pattern$build_pattern$" |
        awk -F '+' '{print $1 " " $0}' |
        sort -t . -k1,1nr -k2,2nr -k3,3nr |
        awk 'NR == 1 {print $2}')
fi
version_pattern="$core_pattern"'(-[A-Za-z0-9-]+(\.[A-Za-z0-9-]+)*)?'"$build_pattern"
printf '%s\n' "$version" | grep -Eq "^$version_pattern$" || fail "no valid CLI release version"
# Reject embedded newlines even if one line matched the expression.
case "$version" in *[!0-9A-Za-z.+-]*) fail "no valid CLI release version" ;; esac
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

# Bound the whole decompressed tar before inspecting entries. POSIX
# ulimit uses 512-byte blocks (some shells use 1024), so check both limits.
(ulimit -f 264192 && gzip -dc "$task_tmp/archive" > "$task_tmp/archive.tar") ||
    fail "invalid or oversized decompressed archive"
[ "$(wc -c < "$task_tmp/archive.tar")" -le 135266304 ] || fail "decompressed archive exceeds size limit"
entries=$(tar -tf "$task_tmp/archive.tar") || fail "invalid archive"
[ "$entries" = neutron ] || fail "archive must contain only neutron"
details=$(tar -tvf "$task_tmp/archive.tar") || fail "invalid archive entry"
case "$details" in -*) ;; *) fail "archive binary is not a regular file" ;; esac
mkdir -p "$INSTALL_DIR"
staged=$(mktemp "$INSTALL_DIR/.neutron-install.XXXXXX")
tar -xOf "$task_tmp/archive.tar" neutron > "$staged" || fail "archive extraction failed"
bytes=$(wc -c < "$staged")
[ "$bytes" -gt 0 ] && [ "$bytes" -le 134217728 ] || fail "invalid executable size"
[ ! -d "$INSTALL_DIR/neutron" ] || fail "install destination is a directory"
chmod 755 "$staged"
mv -f "$staged" "$INSTALL_DIR/neutron"
printf 'Installed neutron CLI %s to %s/neutron\nRun: neutron version\n' "$version" "$INSTALL_DIR"
