// Package selfupdate handles CLI self-update from GitHub releases.
package selfupdate

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

const (
	githubReleasesAPI   = "https://api.github.com/repos/neutron-build/neutron/releases?per_page=30"
	tagPrefix           = "cli/"
	maxArchiveBytes     = int64(256 << 20)
	maxMetadataBytes    = int64(1 << 20)
	maxReleasePages     = 20
	maxReleaseListBytes = int64(16 << 20)
)

type Release struct {
	TagName    string  `json:"tag_name"`
	Body       string  `json:"body"`
	Assets     []Asset `json:"assets"`
	Draft      bool    `json:"draft"`
	Prerelease bool    `json:"prerelease"`
}

func isJSONNull(raw json.RawMessage) bool {
	return bytes.Equal(bytes.TrimSpace(raw), []byte("null"))
}

// UnmarshalJSON enforces strict field types matching scripts/install.sh so
// explicit JSON null values for eligibility fields are rejected rather than
// decoded as zero values.
func (r *Release) UnmarshalJSON(data []byte) error {
	if isJSONNull(data) {
		return fmt.Errorf("expected a JSON release object")
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	var parsed Release
	if raw, ok := fields["tag_name"]; ok {
		if isJSONNull(raw) {
			return fmt.Errorf("invalid release field tag_name")
		}
		if err := json.Unmarshal(raw, &parsed.TagName); err != nil {
			return fmt.Errorf("invalid release field tag_name: %w", err)
		}
	}
	if raw, ok := fields["draft"]; ok {
		if isJSONNull(raw) {
			return fmt.Errorf("invalid release field draft")
		}
		if err := json.Unmarshal(raw, &parsed.Draft); err != nil {
			return fmt.Errorf("invalid release field draft: %w", err)
		}
	}
	if raw, ok := fields["prerelease"]; ok {
		if isJSONNull(raw) {
			return fmt.Errorf("invalid release field prerelease")
		}
		if err := json.Unmarshal(raw, &parsed.Prerelease); err != nil {
			return fmt.Errorf("invalid release field prerelease: %w", err)
		}
	}
	if raw, ok := fields["body"]; ok && !isJSONNull(raw) {
		if err := json.Unmarshal(raw, &parsed.Body); err != nil {
			return fmt.Errorf("invalid release field body: %w", err)
		}
	}
	if raw, ok := fields["assets"]; ok && !isJSONNull(raw) {
		if err := json.Unmarshal(raw, &parsed.Assets); err != nil {
			return fmt.Errorf("invalid release field assets: %w", err)
		}
	}
	*r = parsed
	return nil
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
	_, n, err := c.fetchWithHeaders(ctx, address, dst, limit, timeout)
	return n, err
}

func (c releaseClient) fetchWithHeaders(ctx context.Context, address string, dst io.Writer, limit int64, timeout time.Duration) (http.Header, int64, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if err != nil {
		return nil, 0, err
	}
	if err := c.validate(req.URL); err != nil {
		return nil, 0, err
	}
	req.Header.Set("Accept-Encoding", "identity")
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, 0, fmt.Errorf("HTTP %d fetching release data", resp.StatusCode)
	}
	if resp.ContentLength > limit {
		return nil, 0, fmt.Errorf("release download exceeds %d bytes", limit)
	}
	n, err := io.Copy(dst, io.LimitReader(resp.Body, limit+1))
	if n > limit {
		return nil, n, fmt.Errorf("release download exceeds %d bytes", limit)
	}
	if err == nil {
		// A response that ends as the deadline cancels it can read as complete.
		err = ctx.Err()
	}
	return resp.Header, n, err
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
	var latest *Release
	var highest semver
	remaining := maxReleaseListBytes
	for page := 0; endpoint != ""; page++ {
		if page >= maxReleasePages || remaining == 0 {
			return nil, false, fmt.Errorf("incomplete release discovery: pagination limit exceeded")
		}
		var body bytes.Buffer
		headers, n, err := c.fetchWithHeaders(ctx, endpoint, &body, remaining, 10*time.Second)
		if err != nil {
			return nil, false, fmt.Errorf("incomplete release discovery: %w", err)
		}
		remaining -= n
		var releases []*Release
		if err := json.Unmarshal(body.Bytes(), &releases); err != nil {
			return nil, false, fmt.Errorf("invalid release listing: %w", err)
		}
		if releases == nil {
			return nil, false, fmt.Errorf("invalid release listing: expected a JSON array")
		}
		for _, release := range releases {
			if release == nil {
				return nil, false, fmt.Errorf("invalid release listing: expected a JSON release object")
			}
			candidate, ok := eligibleRelease(release, len(current.prerelease) > 0)
			if ok && (latest == nil || compareParsedSemver(candidate, highest) > 0) {
				latest, highest = release, candidate
			}
		}
		endpoint, err = nextReleasePage(headers.Values("Link"))
		if err != nil {
			return nil, false, fmt.Errorf("incomplete release discovery: %w", err)
		}
		if endpoint != "" {
			next, err := url.Parse(endpoint)
			if err == nil {
				err = c.validate(next)
			}
			if err != nil {
				return nil, false, fmt.Errorf("incomplete release discovery: %w", err)
			}
		}
	}
	if latest == nil {
		return nil, false, fmt.Errorf("no eligible CLI releases found")
	}
	return latest, compareParsedSemver(highest, current) > 0, nil
}

// GitHub uses absolute URI targets followed by a quoted relation name.
var releaseLink = regexp.MustCompile(`^<([^<>[:space:]]+)>[ 	]*;[ 	]*rel="([a-z]+)"[ 	]*(,|$)`)

func nextReleasePage(headers []string) (string, error) {
	var next string
	for _, header := range headers {
		for header = strings.TrimSpace(header); header != ""; {
			match := releaseLink.FindStringSubmatch(header)
			if match == nil {
				return "", fmt.Errorf("invalid release pagination Link")
			}
			if match[2] == "next" {
				if next != "" {
					return "", fmt.Errorf("multiple next release pages")
				}
				next = match[1]
			}
			header = strings.TrimSpace(header[len(match[0]):])
		}
	}
	return next, nil
}

func eligibleRelease(release *Release, allowPrerelease bool) (semver, bool) {
	version, ok := strings.CutPrefix(release.TagName, "cli/v")
	if !ok || release.Draft {
		return semver{}, false
	}
	candidate, ok := parseReleaseVersion(version)
	return candidate, ok && (allowPrerelease || (!release.Prerelease && len(candidate.prerelease) == 0))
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

// parseSemverVersion parses SemVer with uint64 numeric identifiers.
func parseSemverVersion(v string) (semver, bool) {
	if !versionPattern.MatchString(v) {
		return semver{}, false
	}
	if i := strings.IndexByte(v, '+'); i >= 0 {
		v = v[:i]
	}
	core, pre := v, ""
	if i := strings.IndexByte(v, '-'); i >= 0 {
		core, pre = v[:i], v[i+1:]
	}

	var s semver
	parts := strings.Split(core, ".")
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
// are numeric, lexically otherwise, and numeric identifiers sort before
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
