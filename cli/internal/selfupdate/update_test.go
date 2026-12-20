package selfupdate

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestExtractVersion(t *testing.T) {
	tests := []struct {
		tag  string
		want string
	}{
		{"cli/v1.2.3", "1.2.3"},
		{"cli/1.2.3", "1.2.3"},
		{"v1.2.3", "1.2.3"},
		{"1.2.3", "1.2.3"},
		{"cli/v0.1.0-beta", "0.1.0-beta"},
	}
	for _, tt := range tests {
		t.Run(tt.tag, func(t *testing.T) {
			got := extractVersion(tt.tag)
			if got != tt.want {
				t.Errorf("extractVersion(%q) = %q, want %q", tt.tag, got, tt.want)
			}
		})
	}
}

func TestNormalizeVersion(t *testing.T) {
	tests := []struct {
		input string
		want  string
	}{
		{"v1.2.3", "1.2.3"},
		{"1.2.3", "1.2.3"},
		{"v0.1.0", "0.1.0"},
	}
	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			got := normalizeVersion(tt.input)
			if got != tt.want {
				t.Errorf("normalizeVersion(%q) = %q, want %q", tt.input, got, tt.want)
			}
		})
	}
}

func TestCompareSemver(t *testing.T) {
	tests := []struct {
		a, b string
		want int // >0 means a>b, <0 means a<b, 0 means equal
	}{
		{"1.0.0", "1.0.0", 0},
		{"1.0.1", "1.0.0", 1},
		{"1.0.0", "1.0.1", -1},
		{"2.0.0", "1.0.0", 1},
		{"1.1.0", "1.0.0", 1},
		{"1.0.0", "2.0.0", -1},
		{"0.2.0", "0.1.0", 1},
		{"0.1.1", "0.1.0", 1},
		{"10.0.0", "9.0.0", 1},
		{"1.10.0", "1.9.0", 1},
		// Prerelease precedence: a release outranks its own prereleases,
		// so an rc upgrades to the final (audit neutron-10).
		{"1.2.3", "1.2.3-rc.1", 1},
		{"1.2.3-rc.1", "1.2.3", -1},
		{"1.2.3-rc.1", "1.2.3-rc.1", 0},
		{"1.2.3-rc.2", "1.2.3-rc.10", -1},
		{"1.2.3-alpha", "1.2.3-beta", -1},
		// SemVer spec section 11 ordering example.
		{"1.0.0-alpha", "1.0.0-alpha.1", -1},
		{"1.0.0-alpha.1", "1.0.0-alpha.beta", -1},
		{"1.0.0-alpha.beta", "1.0.0-beta", -1},
		{"1.0.0-beta", "1.0.0-beta.2", -1},
		{"1.0.0-beta.2", "1.0.0-beta.11", -1},
		{"1.0.0-beta.11", "1.0.0-rc.1", -1},
		{"1.0.0-rc.1", "1.0.0", -1},
		// Build metadata never affects ordering.
		{"1.2.3+build.7", "1.2.3", 0},
		{"1.2.3+build.7", "1.2.4+build.1", -1},
		{"1.2.3+1", "1.2.3+2", 0},
		// Malformed versions compare below valid ones so a bad tag can
		// never look "newer" by accident.
		{"1.0.0", "not-a-version", 1},
		{"not-a-version", "1.0.0", -1},
		{"not-a-version", "also junk", 0},
	}
	for _, tt := range tests {
		t.Run(tt.a+"_vs_"+tt.b, func(t *testing.T) {
			got := compareSemver(tt.a, tt.b)
			switch {
			case tt.want > 0 && got <= 0:
				t.Errorf("compareSemver(%q, %q) = %d, want >0", tt.a, tt.b, got)
			case tt.want < 0 && got >= 0:
				t.Errorf("compareSemver(%q, %q) = %d, want <0", tt.a, tt.b, got)
			case tt.want == 0 && got != 0:
				t.Errorf("compareSemver(%q, %q) = %d, want 0", tt.a, tt.b, got)
			}
		})
	}
}

func TestParseSemverVersion(t *testing.T) {
	valid := []struct {
		input string
		want  semver
	}{
		{"1.2.3", semver{1, 2, 3, nil}},
		{"0.1.0", semver{0, 1, 0, nil}},
		{"10.20.30", semver{10, 20, 30, nil}},
		{"1.2.3-beta", semver{1, 2, 3, []string{"beta"}}},
		{"0.1.0-rc1", semver{0, 1, 0, []string{"rc1"}}},
		{"1.2.3-rc.1", semver{1, 2, 3, []string{"rc", "1"}}},
		{"1.2.3-0.3.7", semver{1, 2, 3, []string{"0", "3", "7"}}},
		{"1.2.3-x.7.z.92", semver{1, 2, 3, []string{"x", "7", "z", "92"}}},
		{"1.2.3+build.7", semver{1, 2, 3, nil}},
		{"1.2.3-rc.1+build.5", semver{1, 2, 3, []string{"rc", "1"}}},
		{"18446744073709551615.0.0", semver{18446744073709551615, 0, 0, nil}},
	}
	for _, tt := range valid {
		t.Run(tt.input, func(t *testing.T) {
			got, ok := parseSemverVersion(tt.input)
			if !ok {
				t.Fatalf("parseSemverVersion(%q) rejected a valid version", tt.input)
			}
			if got.major != tt.want.major || got.minor != tt.want.minor || got.patch != tt.want.patch {
				t.Errorf("core = %d.%d.%d, want %d.%d.%d", got.major, got.minor, got.patch, tt.want.major, tt.want.minor, tt.want.patch)
			}
			if len(got.prerelease) != len(tt.want.prerelease) {
				t.Fatalf("prerelease = %v, want %v", got.prerelease, tt.want.prerelease)
			}
			for i := range got.prerelease {
				if got.prerelease[i] != tt.want.prerelease[i] {
					t.Errorf("prerelease[%d] = %q, want %q", i, got.prerelease[i], tt.want.prerelease[i])
				}
			}
		})
	}

	invalid := []string{
		"",
		"junk",
		"1.2.3.4",
		"1.02.3",      // leading zero in numeric identifier
		"1.2.3-01",    // leading zero in numeric prerelease identifier
		"1.2.3-rc..1", // empty prerelease identifier
		"1.2.3-rc.1.", // trailing empty identifier
		"1.2.3-rc_1",  // underscore is not legal in identifiers
		"1.2.3-beta!", // punctuation outside the identifier set
		"1.2.x",
		"v1.2.3",                   // leading v must be stripped by the caller
		"1.2.3 ",                   // whitespace
		"18446744073709551616.0.0", // overflow
	}
	for _, tt := range invalid {
		t.Run("invalid:"+tt, func(t *testing.T) {
			if _, ok := parseSemverVersion(tt); ok {
				t.Errorf("parseSemverVersion(%q) accepted a malformed version", tt)
			}
		})
	}
}

func TestCheckForUpdateDevVersion(t *testing.T) {
	// "dev" version should always return no update available
	release, hasUpdate, err := CheckForUpdate("dev")
	if err != nil {
		t.Fatalf("CheckForUpdate(dev) error: %v", err)
	}
	if hasUpdate {
		t.Error("hasUpdate should be false for dev version")
	}
	if release != nil {
		t.Error("release should be nil for dev version")
	}
}

func TestDetectInstallMethod(t *testing.T) {
	method := DetectInstallMethod()
	// Should return either InstallDirect or InstallHomebrew
	if method != InstallDirect && method != InstallHomebrew {
		t.Errorf("DetectInstallMethod() = %d, want InstallDirect or InstallHomebrew", method)
	}
}

func TestInstallMethodConstants(t *testing.T) {
	if InstallDirect == InstallHomebrew {
		t.Error("InstallDirect == InstallHomebrew, should be different")
	}
}

func TestReleaseStruct(t *testing.T) {
	r := Release{
		TagName: "cli/v1.0.0",
		Body:    "Release notes",
		Assets: []Asset{
			{Name: "neutron_1.0.0_darwin_arm64.tar.gz", BrowserDownloadURL: "https://example.com/download"},
		},
	}
	if r.TagName != "cli/v1.0.0" {
		t.Errorf("TagName = %q", r.TagName)
	}
	if len(r.Assets) != 1 {
		t.Errorf("Assets len = %d", len(r.Assets))
	}
}

func localReleaseClient(server *httptest.Server) releaseClient {
	return newReleaseClient(server.Client().Transport, func(u *url.URL) bool {
		return "https://"+u.Host == server.URL
	})
}

func tarFixture(t *testing.T, name string, kind byte, payload []byte) []byte {
	t.Helper()
	var archive bytes.Buffer
	gz := gzip.NewWriter(&archive)
	tw := tar.NewWriter(gz)
	header := tar.Header{Name: name, Typeflag: kind, Mode: 0755, Size: int64(len(payload))}
	if kind == tar.TypeSymlink || kind == tar.TypeLink {
		header.Linkname = "target"
	}
	must(t, tw.WriteHeader(&header))
	_, err := tw.Write(payload)
	must(t, err)
	must(t, tw.Close())
	must(t, gz.Close())
	return archive.Bytes()
}

func zipFixture(t *testing.T, name string, mode os.FileMode, payload []byte) []byte {
	t.Helper()
	var archive bytes.Buffer
	writer := zip.NewWriter(&archive)
	header := &zip.FileHeader{Name: name, Method: zip.Deflate}
	header.SetMode(mode)
	entry, err := writer.CreateHeader(header)
	must(t, err)
	_, err = entry.Write(payload)
	must(t, err)
	must(t, writer.Close())
	return archive.Bytes()
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// useFixtureVersionReader installs a cross-platform version reader for tests
// that write plain text fixture binaries (working identically on Windows and
// Unix), while TestReadInstalledVersionRealBinary exercises the real subprocess
// probe against a compiled Go executable.
func useFixtureVersionReader(t *testing.T) {
	t.Helper()
	orig := installedVersionReader
	installedVersionReader = func(_ context.Context, path string) (string, error) {
		data, err := os.ReadFile(path)
		if err != nil {
			return "", err
		}
		line := strings.TrimSpace(string(data))
		if !strings.HasPrefix(line, "neutron version ") {
			return "", fmt.Errorf("unexpected fixture version %q", line)
		}
		ver := normalizeVersion(strings.TrimSpace(strings.TrimPrefix(line, "neutron version ")))
		if _, ok := parseSemverVersion(ver); !ok {
			return "", fmt.Errorf("invalid fixture semver %q", ver)
		}
		return ver, nil
	}
	t.Cleanup(func() { installedVersionReader = orig })
}

func TestSignedUpgrade(t *testing.T) {
	useFixtureVersionReader(t)
	signer := newTestSigner(t)
	wrong := newTestSigner(t)
	for _, problem := range []string{"valid", "unsigned", "missing signature response", "bad signature",
		"wrong key", "tampered manifest", "noncanonical", "tampered archive", "wrong version",
		"wrong platform", "wrong filename", "wrong size", "downgrade", "stable to prerelease",
		"missing mldsa", "missing mldsa response", "bad mldsa", "wrong mldsa key", "short mldsa"} {
		t.Run(problem, func(t *testing.T) {
			version, current, platform := "1.2.3", "1.2.2", "linux"
			if problem == "downgrade" {
				current = "1.2.4"
			}
			if problem == "stable to prerelease" {
				version = "1.2.3-rc.1"
			}
			archive := tarFixture(t, "neutron", tar.TypeReg, []byte("new binary"))
			hash := sha256.Sum256(archive)
			size := len(archive)
			if problem == "wrong size" {
				size++
			}
			if problem == "wrong platform" {
				platform = "darwin"
			}
			name, _ := archiveName(version, platform, "amd64")
			if problem == "wrong filename" {
				name += ".other"
			}
			signedVersion := version
			if problem == "wrong version" {
				signedVersion = "1.2.1"
			}
			manifest := []byte(fmt.Sprintf("%s\n%s %s amd64 %s %d %x\n", manifestHeader, signedVersion, platform, name, size, hash))
			if problem == "noncanonical" {
				manifest = append(manifest, '\n')
			}
			signature, pqSignature := signer.sign(manifest)
			switch problem {
			case "wrong key":
				signature, _ = wrong.sign(manifest)
			case "wrong mldsa key":
				_, pqSignature = wrong.sign(manifest)
			case "bad signature":
				signature[0] ^= 1
			case "bad mldsa":
				pqSignature[len(pqSignature)/2] ^= 1
			case "short mldsa":
				pqSignature = pqSignature[:len(pqSignature)-1]
			case "tampered manifest":
				manifest[0] ^= 1
			case "tampered archive":
				archive[len(archive)/2] ^= 1
			}

			asset, _ := archiveName(version, "linux", "amd64")
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/" + manifestName:
					w.Write(manifest)
				case "/" + signatureName:
					if problem == "missing signature response" {
						http.NotFound(w, r)
						return
					}
					w.Write(signature)
				case "/" + mldsaSignatureName:
					if problem == "missing mldsa response" {
						http.NotFound(w, r)
						return
					}
					w.Write(pqSignature)
				case "/" + asset:
					switch problem {
					case "valid", "wrong size", "tampered archive":
						w.Write(archive)
					default:
						t.Error("archive was requested before release metadata was accepted")
						http.Error(w, "unexpected archive request", http.StatusBadRequest)
					}
				default:
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()
			release := Release{TagName: "cli/v" + version, Assets: []Asset{
				{asset, srv.URL + "/" + asset},
				{manifestName, srv.URL + "/" + manifestName},
			}}
			if problem != "unsigned" {
				release.Assets = append(release.Assets, Asset{signatureName, srv.URL + "/" + signatureName})
			}
			if problem != "missing mldsa" {
				release.Assets = append(release.Assets, Asset{mldsaSignatureName, srv.URL + "/" + mldsaSignatureName})
			}
			execPath := filepath.Join(t.TempDir(), "neutron")
			oldBin := fmt.Sprintf("neutron version %s\n", current)
			if problem == "non-semver current" {
				oldBin = "neutron version 1.0.0\n"
			}
			must(t, os.WriteFile(execPath, []byte(oldBin), 0755))
			expected, err := snapshotExecutable(context.Background(), execPath)
			must(t, err)
			err = localReleaseClient(srv).downloadAndReplace(context.Background(), &release, current, signer.keys(), "linux", "amd64", expected)
			want := oldBin
			if problem == "valid" {
				must(t, err)
				want = "new binary"
			} else if err == nil {
				t.Fatal("ineligible release was installed")
			}
			got, err := os.ReadFile(execPath)
			must(t, err)
			if string(got) != want {
				t.Fatalf("installed executable = %q, want %q", got, want)
			}
		})
	}
}

func TestCheckForUpdateUnsorted(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `[{"tag_name":"cli/v2.0.0"},{"tag_name":"cli/v3.0.0-rc.1"},
          {"tag_name":"cli/v2.10.0"},{"tag_name":"cli/v999.0.0","draft":true},{"tag_name":"cli/v2.1.0"}]`)
	}))
	defer srv.Close()
	for _, test := range []struct {
		current, latest string
		update          bool
	}{
		{"1.0.0", "cli/v2.10.0", true},
		{"3.0.0", "cli/v2.10.0", false},
		{"2.0.0-rc.1", "cli/v3.0.0-rc.1", true},
	} {
		release, update, err := localReleaseClient(srv).checkForUpdate(context.Background(), srv.URL, test.current)
		must(t, err)
		if release.TagName != test.latest || update != test.update {
			t.Errorf("for %s: got %s, update=%t", test.current, release.TagName, update)
		}
	}
}

func TestFetchTransportAndBounds(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/cross-host":
			http.Redirect(w, r, "https://untrusted.invalid/archive", http.StatusFound)
		case "/insecure":
			http.Redirect(w, r, "http://"+r.Host+"/archive", http.StatusFound)
		case "/allowed":
			http.Redirect(w, r, "/ok", http.StatusFound)
		case "/ok":
			io.WriteString(w, "ok")
		case "/chunked":
			w.(http.Flusher).Flush()
			io.WriteString(w, strings.Repeat("x", 33))
		case "/known-length":
			io.WriteString(w, strings.Repeat("x", 33))
		case "/stall":
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	client := localReleaseClient(srv)
	for _, test := range []struct{ address, want string }{
		{strings.Replace(srv.URL, "https:", "http:", 1), "untrusted"},
		{srv.URL + "/cross-host", "untrusted"}, {srv.URL + "/insecure", "untrusted"},
		{srv.URL + "/chunked", "exceeds"}, {srv.URL + "/known-length", "exceeds"},
		{srv.URL + "/missing", "404"}, {srv.URL + "/stall", "deadline"},
		{srv.URL + "/allowed", ""},
	} {
		t.Run(test.address, func(t *testing.T) {
			_, err := client.fetch(context.Background(), test.address, io.Discard, 32, 250*time.Millisecond)
			if test.want == "" {
				must(t, err)
			} else if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("expected %q error, got %v", test.want, err)
			}
		})
	}
}

// A server that ends its response as the client gives up can make a cut-off
// body look complete. The deadline has still passed, so it must be an error.
func TestFetchRejectsCleanEOFAfterDeadline(t *testing.T) {
	client := newReleaseClient(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, ContentLength: -1, Header: http.Header{},
			Body: io.NopCloser(eofAfter{r.Context().Done()}), Request: r}, nil
	}), func(*url.URL) bool { return true })
	_, err := client.fetch(context.Background(), "https://release.test/stall", io.Discard, 32, 20*time.Millisecond)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected a deadline error, got %v", err)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// eofAfter reads as an empty stream that ends once its channel closes.
type eofAfter struct{ done <-chan struct{} }

func (e eofAfter) Read([]byte) (int, error) {
	<-e.done
	return 0, io.EOF
}

func TestStrictArchiveExtraction(t *testing.T) {
	payload := []byte("new binary")
	for _, test := range []struct {
		name, format string
		archive      []byte
		valid        bool
	}{
		{"tar valid", "tar.gz", tarFixture(t, "neutron", tar.TypeReg, payload), true},
		{"tar traversal", "tar.gz", tarFixture(t, "../neutron", tar.TypeReg, payload), false},
		{"tar link", "tar.gz", tarFixture(t, "neutron", tar.TypeSymlink, nil), false},
		{"tar hard link", "tar.gz", tarFixture(t, "neutron", tar.TypeLink, nil), false},
		{"tar unexpected", "tar.gz", tarFixture(t, "README.md", tar.TypeReg, payload), false},
		{"tar bomb", "tar.gz", tarFixture(t, "neutron", tar.TypeReg, make([]byte, 1<<20)), false},
		{"zip valid", "zip", zipFixture(t, "neutron.exe", 0755, payload), true},
		{"zip traversal", "zip", zipFixture(t, "../neutron.exe", 0755, payload), false},
		{"zip symlink", "zip", zipFixture(t, "neutron.exe", os.ModeSymlink, payload), false},
		{"zip unexpected", "zip", zipFixture(t, "README.md", 0644, payload), false},
		{"zip bomb", "zip", zipFixture(t, "neutron.exe", 0755, make([]byte, 1<<20)), false},
	} {
		t.Run(test.name, func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "archive")
			must(t, os.WriteFile(file, test.archive, 0600))
			var extracted bytes.Buffer
			err := extractBinary(file, test.format, &extracted, 1024)
			if test.valid {
				must(t, err)
				if !bytes.Equal(extracted.Bytes(), payload) {
					t.Fatalf("extracted %q, want %q", extracted.Bytes(), payload)
				}
			} else if err == nil || extracted.Len() != 0 {
				t.Fatalf("rejected archive wrote %d bytes, error %v", extracted.Len(), err)
			}
		})
	}
}

func TestTarRejectsTrailingData(t *testing.T) {
	archive := tarFixture(t, "neutron", tar.TypeReg, []byte("binary"))
	for _, test := range []struct {
		name string
		data []byte
		want string
	}{
		{"extra gzip member", []byte("unexpected"), "nonzero padding"},
		{"zero padding bomb", make([]byte, 2<<20), "extraction limit"},
	} {
		t.Run(test.name, func(t *testing.T) {
			var trailing bytes.Buffer
			gz := gzip.NewWriter(&trailing)
			_, err := gz.Write(test.data)
			must(t, err)
			must(t, gz.Close())
			file := filepath.Join(t.TempDir(), "archive")
			must(t, os.WriteFile(file, append(bytes.Clone(archive), trailing.Bytes()...), 0600))
			err = extractBinary(file, "tar.gz", io.Discard, 1024)
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("expected %q error, got %v", test.want, err)
			}
		})
	}
}

func TestSwapBinary(t *testing.T) {
	for _, problem := range []string{"success", "rename fails", "verification fails", "rollback fails"} {
		t.Run(problem, func(t *testing.T) {
			dir := t.TempDir()
			original, staged, backup := filepath.Join(dir, "neutron"), filepath.Join(dir, "new"), filepath.Join(dir, "original")
			must(t, os.WriteFile(original, []byte("old binary"), 0750))
			must(t, os.WriteFile(staged, []byte("new binary"), 0600))
			rename := func(src, dst string) error {
				if problem == "rename fails" || (src == backup && problem == "rollback fails") {
					return fmt.Errorf("simulated rename failure")
				}
				return os.Rename(src, dst)
			}
			verify := func(path string, info os.FileInfo) error {
				must(t, verifySwap(path, info))
				saved, err := os.ReadFile(backup)
				must(t, err)
				if string(saved) != "old binary" {
					t.Fatalf("backup was not preserved: %q", saved)
				}
				if problem == "verification fails" || problem == "rollback fails" {
					return fmt.Errorf("simulated verification failure")
				}
				return nil
			}
			err := swapBinary(original, staged, backup, rename, verify)
			if (err == nil) != (problem == "success") {
				t.Fatalf("unexpected swap error: %v", err)
			}
			want := "old binary"
			if problem == "success" || problem == "rollback fails" {
				want = "new binary"
			}
			got, err := os.ReadFile(original)
			must(t, err)
			if string(got) != want {
				t.Fatalf("installed executable = %q, want %q", got, want)
			}
			if problem == "rollback fails" {
				got, err := os.ReadFile(backup)
				must(t, err)
				if string(got) != "old binary" {
					t.Fatalf("rollback backup = %q", got)
				}
			} else if _, err := os.Stat(backup); !os.IsNotExist(err) {
				t.Fatalf("backup left by completed transaction: %v", err)
			}
		})
	}
}

func TestSharedReleaseVersionVectors(t *testing.T) {
	data, err := os.ReadFile("testdata/release-versions.json")
	must(t, err)
	var vectors struct{ Accepted, Rejected []string }
	must(t, json.Unmarshal(data, &vectors))
	for _, cases := range []struct {
		versions []string
		valid    bool
	}{{vectors.Accepted, true}, {vectors.Rejected, false}} {
		for _, version := range cases.versions {
			t.Run(version, func(t *testing.T) {
				if _, valid := parseReleaseVersion(version); valid != cases.valid {
					t.Fatalf("valid = %t, want %t", valid, cases.valid)
				}
			})
		}
	}
}

func TestReleaseDiscoveryPagination(t *testing.T) {
	for _, test := range []struct{ name, wantError string }{
		{"multi-page", ""},
		{"disallowed host", "untrusted release destination"},
		{"page bound", "pagination limit exceeded"},
		{"byte bound", "release download exceeds"},
	} {
		t.Run(test.name, func(t *testing.T) {
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				next := "https://" + r.Host + "/second"
				if test.name == "disallowed host" {
					next = "https://untrusted.invalid/releases"
				}
				if r.URL.Path == "/" || test.name == "page bound" {
					w.Header().Add("Link", fmt.Sprintf(`<%s>; rel="next", <%s>; rel="last"`, next, next))
				}
				if test.name == "byte bound" {
					size := 16
					if r.URL.Path == "/" {
						size = int(maxReleaseListBytes) - 8
					}
					w.Header().Set("Content-Length", fmt.Sprint(size))
					io.WriteString(w, "[]"+strings.Repeat(" ", size-2))
				} else if r.URL.Path == "/" {
					io.WriteString(w, `[{"tag_name":"cli/v1.0.0"},{"tag_name":"cli/v99.0.0","prerelease":true}]`)
				} else {
					io.WriteString(w, `[{"tag_name":"cli/v2.0.0"}]`)
				}
			}))
			defer srv.Close()
			release, update, err := localReleaseClient(srv).checkForUpdate(context.Background(), srv.URL, "1.0.0")
			if test.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), "incomplete release discovery") ||
					!strings.Contains(err.Error(), test.wantError) || release != nil || update {
					t.Fatalf("release=%v, update=%t, error=%v", release, update, err)
				}
				return
			}
			must(t, err)
			if !update || release.TagName != "cli/v2.0.0" {
				t.Fatalf("release=%v, update=%t", release, update)
			}
		})
	}
}

func TestDelayedUpgradeCannotDowngrade(t *testing.T) {
	useFixtureVersionReader(t)
	signer := newTestSigner(t)
	v2Downloading, finishV2 := make(chan struct{}), make(chan struct{})
	v2, v3 := "2.0.0", "3.0.0"
	files := make(map[string][]byte)
	releases := make(map[string]*Release)
	v2Bin := []byte("neutron version 2.0.0\n")
	v3Bin := []byte("neutron version 3.0.0\n")
	bins := map[string][]byte{v2: v2Bin, v3: v3Bin}
	for _, version := range []string{v2, v3} {
		prefix := "/" + version + "/"
		asset, _ := archiveName(version, "linux", "amd64")
		archive := tarFixture(t, "neutron", tar.TypeReg, bins[version])
		manifest := []byte(fmt.Sprintf("%s\n%s linux amd64 %s %d %x\n",
			manifestHeader, version, asset, len(archive), sha256.Sum256(archive)))
		files[prefix+manifestName] = manifest
		files[prefix+signatureName], files[prefix+mldsaSignatureName] = signer.sign(manifest)
		files[prefix+asset] = archive
		releases[version] = &Release{TagName: "cli/v" + version}
	}
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/"+v2+"/neutron_") {
			close(v2Downloading)
			select {
			case <-finishV2:
			case <-r.Context().Done():
				return
			}
		}
		w.Write(files[r.URL.Path])
	}))
	defer srv.Close()
	for version, release := range releases {
		asset, _ := archiveName(version, "linux", "amd64")
		for _, name := range []string{manifestName, signatureName, mldsaSignatureName, asset} {
			release.Assets = append(release.Assets, Asset{name, srv.URL + "/" + version + "/" + name})
		}
	}

	path := filepath.Join(t.TempDir(), "neutron")
	v1Bin := []byte("neutron version 1.0.0\n")
	must(t, os.WriteFile(path, v1Bin, 0755))
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	client := localReleaseClient(srv)
	config, err := json.Marshal(releases[v2])
	must(t, err)
	child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestDelayedUpgradeProcess$")
	child.Env = append(os.Environ(),
		"NEUTRON_TEST_DELAYED_UPDATE=1",
		"NEUTRON_TEST_UPDATE_PATH="+path,
		"NEUTRON_TEST_UPDATE_RELEASE="+string(config),
		"NEUTRON_TEST_UPDATE_HOST="+srv.URL,
		"NEUTRON_TEST_UPDATE_CERT="+hex.EncodeToString(srv.Certificate().Raw),
		"NEUTRON_TEST_UPDATE_KEY="+hex.EncodeToString(signer.edPub),
		"NEUTRON_TEST_UPDATE_MLDSA_KEY="+hex.EncodeToString(signer.pqPubBytes()),
	)
	var output bytes.Buffer
	child.Stdout, child.Stderr = &output, &output
	must(t, child.Start())
	v2Result := make(chan error, 1)
	go func() { v2Result <- child.Wait() }()
	select {
	case <-v2Downloading:
	case err := <-v2Result:
		t.Fatalf("v2 exited before downloading: %v\n%s", err, &output)
	case <-ctx.Done():
		t.Fatal("v2 download did not start")
	}
	originalV3, err := snapshotExecutable(ctx, path)
	must(t, err)
	err = client.downloadAndReplace(ctx, releases[v3], "1.0.0", signer.keys(), "linux", "amd64", originalV3)
	close(finishV2)
	must(t, err)
	if err := <-v2Result; err != nil {
		t.Fatalf("v2 process: %v\n%s", err, &output)
	}
	installed, err := os.ReadFile(path)
	must(t, err)
	if !bytes.Equal(installed, v3Bin) {
		t.Fatalf("installed executable = %q, want %q", installed, v3Bin)
	}
}

func TestDelayedUpgradeProcess(t *testing.T) {
	if os.Getenv("NEUTRON_TEST_DELAYED_UPDATE") != "1" {
		t.Skip("subprocess test entry point")
	}
	useFixtureVersionReader(t)
	var release Release
	must(t, json.Unmarshal([]byte(os.Getenv("NEUTRON_TEST_UPDATE_RELEASE")), &release))
	rawCert, err := hex.DecodeString(os.Getenv("NEUTRON_TEST_UPDATE_CERT"))
	must(t, err)
	cert, err := x509.ParseCertificate(rawCert)
	must(t, err)
	roots := x509.NewCertPool()
	roots.AddCert(cert)
	transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots}}
	client := newReleaseClient(transport, func(u *url.URL) bool {
		return "https://"+u.Host == os.Getenv("NEUTRON_TEST_UPDATE_HOST")
	})
	pub, err := hex.DecodeString(os.Getenv("NEUTRON_TEST_UPDATE_KEY"))
	must(t, err)
	pqRaw, err := hex.DecodeString(os.Getenv("NEUTRON_TEST_UPDATE_MLDSA_KEY"))
	must(t, err)
	keys, err := parseReleaseKeys(base64.StdEncoding.EncodeToString(pub), base64.StdEncoding.EncodeToString(pqRaw))
	must(t, err)
	expected, err := snapshotExecutable(context.Background(), os.Getenv("NEUTRON_TEST_UPDATE_PATH"))
	must(t, err)
	err = client.downloadAndReplace(context.Background(), &release, "1.0.0", keys, "linux", "amd64", expected)
	if err == nil || !strings.Contains(err.Error(), "installed executable changed") {
		t.Fatalf("expected superseded v2 upgrade to abort, got %v", err)
	}
}

func TestDelayedUpgradeSupersededBeforeSnapshot(t *testing.T) {
	useFixtureVersionReader(t)
	signer := newTestSigner(t)
	v2 := "2.0.0"
	asset, _ := archiveName(v2, "linux", "amd64")
	v2Bin := []byte("neutron version 2.0.0\n")
	v3Bin := []byte("neutron version 3.0.0\n")
	archive := tarFixture(t, "neutron", tar.TypeReg, v2Bin)
	manifest := []byte(fmt.Sprintf("%s\n%s linux amd64 %s %d %x\n",
		manifestHeader, v2, asset, len(archive), sha256.Sum256(archive)))
	sig, pqSig := signer.sign(manifest)
	archiveFetched := false
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/" + manifestName:
			w.Write(manifest)
		case "/" + signatureName:
			w.Write(sig)
		case "/" + mldsaSignatureName:
			w.Write(pqSig)
		case "/" + asset:
			archiveFetched = true
			w.Write(archive)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	release := &Release{
		TagName: "cli/v" + v2,
		Assets: []Asset{
			{manifestName, srv.URL + "/" + manifestName},
			{signatureName, srv.URL + "/" + signatureName},
			{mldsaSignatureName, srv.URL + "/" + mldsaSignatureName},
			{asset, srv.URL + "/" + asset},
		},
	}

	// Simulate v3 already replacing v1 on disk BEFORE the running v1 process
	// takes its snapshot.
	path := filepath.Join(t.TempDir(), "neutron")
	must(t, os.WriteFile(path, v3Bin, 0755))
	expected, err := snapshotExecutable(context.Background(), path)
	must(t, err)
	if expected.Version() != "3.0.0" {
		t.Fatalf("snapshot version = %q, want 3.0.0", expected.Version())
	}

	// 1. downloadAndReplace must reject v2 against the installed v3 binary
	// even though the caller reports running version 1.0.0.
	err = localReleaseClient(srv).downloadAndReplace(context.Background(), release, "1.0.0", signer.keys(), "linux", "amd64", expected)
	if err == nil || !strings.Contains(err.Error(), "supersedes candidate") {
		t.Fatalf("expected pre-snapshot v3 to reject v2, got %v", err)
	}
	if archiveFetched {
		t.Fatal("archive was fetched even though installed executable already superseded candidate")
	}

	// 2. Even if installArchive is invoked directly with a stale/omitted
	// snapshot version matching v3's digest, the under-lock version check
	// must still read v3 from disk and refuse to downgrade to v2.
	archivePath := filepath.Join(t.TempDir(), "release.tar.gz")
	must(t, os.WriteFile(archivePath, archive, 0600))
	staleExpected := InstalledExecutable{path: expected.path, digest: expected.digest}
	err = installArchive(context.Background(), staleExpected, release, archivePath, "tar.gz")
	if err == nil || !strings.Contains(err.Error(), "supersedes candidate") {
		t.Fatalf("expected under-lock version check to reject v2, got %v", err)
	}
	installed, err := os.ReadFile(path)
	must(t, err)
	if !bytes.Equal(installed, v3Bin) {
		t.Fatalf("installed executable = %q, want %q", installed, v3Bin)
	}
}

func TestSharedMalformedReleaseListings(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("testdata", "malformed-releases.json"))
	must(t, err)
	var cases []struct {
		Name string `json:"name"`
		Body string `json:"body"`
	}
	must(t, json.Unmarshal(raw, &cases))
	for _, tc := range cases {
		t.Run(tc.Name, func(t *testing.T) {
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				io.WriteString(w, tc.Body)
			}))
			defer srv.Close()
			release, update, err := localReleaseClient(srv).checkForUpdate(context.Background(), srv.URL, "1.0.0")
			if err == nil || release != nil || update {
				t.Fatalf("malformed listing %q accepted: release=%v update=%t err=%v", tc.Name, release, update, err)
			}
		})
	}
}

func TestReadInstalledVersionRealBinary(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "neutron")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	build := exec.Command("go", "build", "-trimpath",
		"-ldflags", "-s -w -X github.com/neutron-build/neutron/cli/cmd.version=2.3.4",
		"-o", bin, "../..")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build CLI binary: %v\n%s", err, out)
	}
	got, err := readInstalledVersion(context.Background(), bin)
	must(t, err)
	if got != "2.3.4" {
		t.Fatalf("readInstalledVersion = %q, want 2.3.4", got)
	}
}

func TestInterruptedUpgradeRecovery(t *testing.T) {
	useFixtureVersionReader(t)
	for _, state := range []string{"staging only", "original still installed", "replacement installed", "installed missing", "unknown installed"} {
		t.Run(state, func(t *testing.T) {
			root := t.TempDir()
			path := filepath.Join(root, "neutron")
			origBin := []byte("neutron version 1.0.0\n")
			staleBin := []byte("neutron version 1.5.0\n")
			upgradeBin := []byte("neutron version 2.0.0\n")
			must(t, os.WriteFile(path, origBin, 0755))
			expected, err := snapshotExecutable(context.Background(), path)
			must(t, err)
			transaction := path + ".update"
			must(t, os.Mkdir(transaction, 0700))
			newFile := filepath.Join(transaction, "new")
			candidate := filepath.Join(transaction, "candidate")
			backup := filepath.Join(transaction, "original")
			must(t, os.WriteFile(newFile, staleBin, 0755))
			lock, err := os.OpenFile(path+".update.lock", os.O_CREATE|os.O_RDWR, 0600)
			must(t, err)
			must(t, lockFile(lock))
			must(t, lock.Close())
			if state != "staging only" {
				must(t, os.Link(path, backup))
			}
			switch state {
			case "replacement installed":
				must(t, os.Link(newFile, candidate))
				must(t, os.Rename(newFile, path))
			case "installed missing":
				must(t, os.Remove(path))
			case "unknown installed":
				must(t, os.Rename(newFile, path))
			}
			archive := filepath.Join(root, "release.tar.gz")
			must(t, os.WriteFile(archive, tarFixture(t, "neutron", tar.TypeReg, upgradeBin), 0600))
			release := &Release{TagName: "cli/v2.0.0"}
			err = installArchive(context.Background(), expected, release, archive, "tar.gz")
			want := upgradeBin
			switch state {
			case "replacement installed":
				want = staleBin
				if err == nil || !strings.Contains(err.Error(), "installed executable changed") {
					t.Fatalf("expected existing replacement to survive, got %v", err)
				}
			case "unknown installed":
				want = staleBin
				if err == nil || !strings.Contains(err.Error(), "backup preserved") {
					t.Fatalf("expected backup preservation error, got %v", err)
				}
				saved, err := os.ReadFile(backup)
				must(t, err)
				if !bytes.Equal(saved, origBin) {
					t.Fatalf("backup = %q, want %q", saved, origBin)
				}
			default:
				must(t, err)
			}
			installed, err := os.ReadFile(path)
			must(t, err)
			if !bytes.Equal(installed, want) {
				t.Fatalf("installed = %q, want %q", installed, want)
			}
			if state != "unknown installed" {
				if _, err := os.Stat(transaction); !os.IsNotExist(err) {
					t.Fatalf("transaction remains after recovery: %v", err)
				}
			}
		})
	}
}
