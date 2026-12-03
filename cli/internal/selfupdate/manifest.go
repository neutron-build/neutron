package selfupdate

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"time"
)

// Supplied at build time by package.sh. The installed executable pins this
// raw Ed25519 public key. Local builds without a provisioned pin fail closed.
var releasePublicKey string

const (
	manifestName   = "neutron-manifest-v1.txt"
	signatureName  = manifestName + ".sig"
	manifestHeader = "neutron-cli-release-v1"
)

var (
	versionPattern = regexp.MustCompile(`^[0-9]+\.[0-9]+\.[0-9]+(-[A-Za-z0-9-]+(\.[A-Za-z0-9-]+)*)?(\+[A-Za-z0-9-]+(\.[A-Za-z0-9-]+)*)?$`)
	hashPattern    = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

func parseReleaseVersion(version string) (semver, bool) {
	return parseSemverVersion(version)
}

func archiveName(version, goos, arch string) (name, format string) {
	format = "tar.gz"
	if goos == "windows" {
		format = "zip"
	}
	return fmt.Sprintf("neutron_%s_%s_%s.%s", version, goos, arch, format), format
}

type manifestAsset struct {
	size int64
	hash string
}

func verifyManifest(body, signature []byte, key ed25519.PublicKey, version, targetOS, targetArch string) (manifestAsset, error) {
	if len(key) != ed25519.PublicKeySize || !ed25519.Verify(key, body, signature) {
		return manifestAsset{}, fmt.Errorf("invalid release manifest signature")
	}

	// Each row is six single-space-separated ASCII fields. Rows are
	// strictly sorted by artifact name, so duplicate names are invalid.
	lines := strings.Split(string(body), "\n")
	if len(lines) < 3 || lines[0] != manifestHeader || lines[len(lines)-1] != "" {
		return manifestAsset{}, fmt.Errorf("invalid release manifest framing")
	}
	var selected manifestAsset
	previous := ""
	for _, line := range lines[1 : len(lines)-1] {
		fields := strings.Split(line, " ")
		if len(fields) != 6 || fields[0] != version {
			return manifestAsset{}, fmt.Errorf("invalid release manifest version or row")
		}
		goos, arch, name := fields[1], fields[2], fields[3]
		size, err := strconv.ParseInt(fields[4], 10, 64)
		if err != nil || size <= 0 || size > maxArchiveBytes || strconv.FormatInt(size, 10) != fields[4] ||
			!hashPattern.MatchString(fields[5]) || name <= previous {
			return manifestAsset{}, fmt.Errorf("non-canonical release manifest row")
		}
		previous = name
		switch {
		case goos == "-" && arch == "-" && (name == "checksums.txt" || name == "install.sh"):
		case (goos == "darwin" || goos == "linux" || goos == "windows") && (arch == "amd64" || arch == "arm64"):
			expected, _ := archiveName(version, goos, arch)
			if name != expected {
				return manifestAsset{}, fmt.Errorf("release manifest artifact does not match its platform")
			}
			if goos == targetOS && arch == targetArch {
				selected = manifestAsset{size, fields[5]}
			}
		default:
			return manifestAsset{}, fmt.Errorf("unknown release manifest asset")
		}
	}
	if selected.size == 0 {
		return manifestAsset{}, fmt.Errorf("signed release manifest has no asset for %s/%s", targetOS, targetArch)
	}
	return selected, nil
}

// DownloadAndReplace authenticates the selected release and installs its binary.
func DownloadAndReplace(ctx context.Context, release *Release, currentVersion string, expected InstalledExecutable) error {
	key, err := base64.StdEncoding.Strict().DecodeString(releasePublicKey)
	if err != nil || len(key) != ed25519.PublicKeySize {
		return fmt.Errorf("CLI release verification key is not provisioned")
	}
	return githubClient.downloadAndReplace(ctx, release, currentVersion, key, runtime.GOOS, runtime.GOARCH, expected)
}

func (c releaseClient) downloadAndReplace(ctx context.Context, release *Release, currentVersion string, key ed25519.PublicKey, goos, arch string, expected InstalledExecutable) error {
	version := extractVersion(release.TagName)
	current, currentValid := parseSemverVersion(normalizeVersion(currentVersion))
	candidate, valid := eligibleRelease(release, len(current.prerelease) > 0)
	if !currentValid || !valid || compareParsedSemver(candidate, current) <= 0 {
		return fmt.Errorf("ineligible CLI upgrade from %q to %q", currentVersion, release.TagName)
	}
	installed, installedValid := parseSemverVersion(normalizeVersion(expected.version))
	if !installedValid {
		return fmt.Errorf("installed executable version %q is not valid semver", expected.version)
	}
	installedCandidate, installedEligible := eligibleRelease(release, len(installed.prerelease) > 0)
	if !installedEligible || compareParsedSemver(installedCandidate, installed) <= 0 {
		return fmt.Errorf("installed executable version %s supersedes candidate %s", expected.version, release.TagName)
	}
	name, format := archiveName(version, goos, arch)
	assets := make(map[string]string)
	for _, asset := range release.Assets {
		switch asset.Name {
		case name, manifestName, signatureName:
			if _, exists := assets[asset.Name]; exists {
				return fmt.Errorf("duplicate release asset %q", asset.Name)
			}
			assets[asset.Name] = asset.BrowserDownloadURL
		}
	}
	for _, required := range []string{manifestName, signatureName, name} {
		if assets[required] == "" {
			return fmt.Errorf("release is missing %s", required)
		}
	}
	var body, sig bytes.Buffer
	if _, err := c.fetch(ctx, assets[manifestName], &body, maxMetadataBytes, 30*time.Second); err != nil {
		return fmt.Errorf("download release manifest: %w", err)
	}
	if _, err := c.fetch(ctx, assets[signatureName], &sig, ed25519.SignatureSize, 30*time.Second); err != nil {
		return fmt.Errorf("download release signature: %w", err)
	}
	metadata, err := verifyManifest(body.Bytes(), sig.Bytes(), key, version, goos, arch)
	if err != nil {
		return err
	}

	tmp, err := os.CreateTemp("", "neutron-update-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	h := sha256.New()
	size, err := c.fetch(ctx, assets[name], io.MultiWriter(tmp, h), metadata.size, 10*time.Minute)
	closeErr := tmp.Close()
	if err != nil {
		return fmt.Errorf("download release archive: %w", err)
	}
	if closeErr != nil {
		return closeErr
	}
	if size != metadata.size || hex.EncodeToString(h.Sum(nil)) != metadata.hash {
		return fmt.Errorf("release archive does not match signed size and SHA-256")
	}
	return installArchive(ctx, expected, release, tmp.Name(), format)
}
