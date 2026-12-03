// Package selfupdate handles CLI self-update from GitHub releases.
package selfupdate

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const (
	githubReleasesAPI   = "https://api.github.com/repos/neutron-build/neutron/releases?per_page=30"
	tagPrefix           = "cli/"
	maxArchiveBytes     = int64(256 << 20)
	maxMetadataBytes    = int64(1 << 20)
	maxReleaseListBytes = int64(16 << 20)
)

type Release struct {
	TagName    string  `json:"tag_name"`
	Body       string  `json:"body"`
	Assets     []Asset `json:"assets"`
	Draft      bool    `json:"draft"`
	Prerelease bool    `json:"prerelease"`
}

type Asset struct {
	Name               string `json:"name"`
	BrowserDownloadURL string `json:"browser_download_url"`
}

// InstallMethod describes how the CLI was installed.
type InstallMethod int

const (
	InstallDirect   InstallMethod = iota // Direct binary (curl, manual)
	InstallHomebrew                      // Homebrew
)

// DetectInstallMethod checks whether the binary lives under a Homebrew Cellar.
func DetectInstallMethod() InstallMethod {
	execPath, err := os.Executable()
	if err != nil {
		return InstallDirect
	}
	resolved, err := filepath.EvalSymlinks(execPath)
	if err != nil {
		resolved = execPath
	}
	if strings.Contains(resolved, "/Cellar/") || strings.Contains(resolved, "/homebrew/") {
		return InstallHomebrew
	}
	return InstallDirect
}

func githubDestination(u *url.URL) bool {
	if u.Port() != "" && u.Port() != "443" {
		return false
	}
	switch u.Hostname() {
	case "api.github.com", "github.com", "objects.githubusercontent.com", "release-assets.githubusercontent.com":
		return true
	}
	return false
}

type releaseClient struct {
	http     *http.Client
	validate func(*url.URL) error
}

func newReleaseClient(transport http.RoundTripper, allowed func(*url.URL) bool) releaseClient {
	validate := func(u *url.URL) error {
		if u.Scheme != "https" || u.User != nil || !allowed(u) {
			return fmt.Errorf("untrusted release destination %s://%s", u.Scheme, u.Host)
		}
		return nil
	}
	return releaseClient{&http.Client{
		Transport: transport,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 10 {
				return fmt.Errorf("too many release redirects")
			}
			return validate(req.URL)
		},
	}, validate}
}

var githubClient = newReleaseClient(nil, githubDestination)

func (c releaseClient) fetch(ctx context.Context, address string, dst io.Writer, limit int64, timeout time.Duration) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if err != nil {
		return 0, err
	}
	if err := c.validate(req.URL); err != nil {
		return 0, err
	}
	req.Header.Set("Accept-Encoding", "identity")
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("HTTP %d fetching release data", resp.StatusCode)
	}
	if resp.ContentLength > limit {
		return 0, fmt.Errorf("release download exceeds %d bytes", limit)
	}
	n, err := io.Copy(dst, io.LimitReader(resp.Body, limit+1))
	if n > limit {
		return n, fmt.Errorf("release download exceeds %d bytes", limit)
	}
	return n, err
}

// CheckForUpdate discovers the highest eligible SemVer in the release listing.
func CheckForUpdate(currentVersion string) (*Release, bool, error) {
	return githubClient.checkForUpdate(context.Background(), githubReleasesAPI, currentVersion)
}

func (c releaseClient) checkForUpdate(ctx context.Context, endpoint, currentVersion string) (*Release, bool, error) {
	if currentVersion == "dev" {
		return nil, false, nil
	}
	current, ok := parseSemverVersion(normalizeVersion(currentVersion))
	if !ok {
		return nil, false, fmt.Errorf("current version %q is not valid semver", currentVersion)
	}
	var body strings.Builder
	if _, err := c.fetch(ctx, endpoint, &body, maxReleaseListBytes, 10*time.Second); err != nil {
		return nil, false, err
	}
	var releases []Release
	if err := json.Unmarshal([]byte(body.String()), &releases); err != nil {
		return nil, false, err
	}

	var latest *Release
	var highest semver
	for i := range releases {
		release := &releases[i]
		version := extractVersion(release.TagName)
		candidate, ok := parseReleaseVersion(version)
		if !ok || release.Draft || release.TagName != "cli/v"+version {
			continue
		}
		if len(current.prerelease) == 0 && (release.Prerelease || len(candidate.prerelease) > 0) {
			continue
		}
		if latest == nil || compareParsedSemver(candidate, highest) > 0 {
			latest, highest = release, candidate
		}
	}
	if latest == nil {
		return nil, false, fmt.Errorf("no eligible CLI releases found")
	}
	return latest, compareParsedSemver(highest, current) > 0, nil
}

// --- Semver helpers (no external dependency) ---

// extractVersion strips the "cli/v" or "cli/" or "v" prefix.
func extractVersion(tag string) string {
	tag = strings.TrimPrefix(tag, tagPrefix)
	tag = strings.TrimPrefix(tag, "v")
	return tag
}

// normalizeVersion strips a leading "v".
func normalizeVersion(v string) string {
	return strings.TrimPrefix(v, "v")
}

// semver is a parsed SemVer 2.0.0 version. Build metadata is dropped at
// parse time: the spec forbids it from participating in precedence.
type semver struct {
	major, minor, patch uint64
	// prerelease identifiers, or nil for a final release
	prerelease []string
}

// parseSemverVersion parses X.Y.Z with optional -prerelease and +build
// parts. Missing minor/patch default to 0 (historical leniency). Every
// present component must be valid: numeric identifiers are digits without
// leading zeros, prerelease identifiers are non-empty alphanumeric-plus
// runs. Malformed input returns ok=false instead of being mangled into a
// plausible number (audit neutron-10).
func parseSemverVersion(v string) (semver, bool) {
	if i := strings.IndexByte(v, '+'); i >= 0 {
		v = v[:i]
	}
	core, pre := v, ""
	if i := strings.IndexByte(v, '-'); i >= 0 {
		core, pre = v[:i], v[i+1:]
	}

	var s semver
	parts := strings.Split(core, ".")
	if len(parts) > 3 {
		return semver{}, false
	}
	dst := []*uint64{&s.major, &s.minor, &s.patch}
	for i, p := range parts {
		n, ok := parseUint64(p)
		if !ok {
			return semver{}, false
		}
		*dst[i] = n
	}

	if pre != "" {
		s.prerelease = strings.Split(pre, ".")
		for _, id := range s.prerelease {
			if !validPrereleaseIdentifier(id) {
				return semver{}, false
			}
		}
	}
	return s, true
}

// parseUint64 accepts digits only, with no leading zeros ("0" alone is
// fine). Anything else — empty, signed, hex, overflow — is rejected.
func parseUint64(s string) (uint64, bool) {
	if s == "" || (len(s) > 1 && s[0] == '0') {
		return 0, false
	}
	var n uint64
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		d := uint64(c - '0')
		if n > (^uint64(0)-d)/10 {
			return 0, false
		}
		n = n*10 + d
	}
	return n, true
}

func validPrereleaseIdentifier(id string) bool {
	if id == "" {
		return false
	}
	allDigits := true
	for i := 0; i < len(id); i++ {
		c := id[i]
		switch {
		case c >= '0' && c <= '9':
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c == '-':
			allDigits = false
		default:
			return false
		}
	}
	// A numeric identifier may not carry leading zeros.
	if allDigits {
		_, ok := parseUint64(id)
		return ok
	}
	return true
}

// compareParsedSemver implements SemVer 2.0.0 precedence over two parsed
// versions.
func compareParsedSemver(a, b semver) int {
	if a.major != b.major {
		return cmpUint64(a.major, b.major)
	}
	if a.minor != b.minor {
		return cmpUint64(a.minor, b.minor)
	}
	if a.patch != b.patch {
		return cmpUint64(a.patch, b.patch)
	}
	return comparePrerelease(a.prerelease, b.prerelease)
}

func cmpUint64(a, b uint64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}

// comparePrerelease follows spec section 11: a release outranks any
// prerelease of the same core; identifiers compare numerically when both
// are numeric, lexically otherwise, and numeric identifiers outrank
// lexical ones; a longer identifier list outranks a prefix of itself.
func comparePrerelease(a, b []string) int {
	if len(a) == 0 && len(b) == 0 {
		return 0
	}
	if len(a) == 0 {
		return 1
	}
	if len(b) == 0 {
		return -1
	}
	for i := 0; i < len(a) && i < len(b); i++ {
		an, aNum := parseUint64(a[i])
		bn, bNum := parseUint64(b[i])
		switch {
		case aNum && bNum:
			if an != bn {
				return cmpUint64(an, bn)
			}
		case aNum:
			return -1
		case bNum:
			return 1
		default:
			if a[i] != b[i] {
				if a[i] < b[i] {
					return -1
				}
				return 1
			}
		}
	}
	return cmpInt(len(a), len(b))
}

func cmpInt(a, b int) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}

// compareSemver returns >0 if a > b, <0 if a < b, 0 if equal, following
// SemVer 2.0.0 precedence including prereleases; build metadata is
// ignored. A malformed version compares below any valid one, and equal to
// another malformed one, so a bad tag can never look "newer" by accident.
func compareSemver(a, b string) int {
	av, aok := parseSemverVersion(a)
	bv, bok := parseSemverVersion(b)
	switch {
	case aok && bok:
		return compareParsedSemver(av, bv)
	case aok:
		return 1
	case bok:
		return -1
	default:
		return 0
	}
}
