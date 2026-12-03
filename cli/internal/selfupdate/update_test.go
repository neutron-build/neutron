package selfupdate

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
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
		{"1.0", semver{1, 0, 0, nil}},
		{"1", semver{1, 0, 0, nil}},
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

func TestSignedUpgrade(t *testing.T) {
	pub, key, err := ed25519.GenerateKey(nil)
	must(t, err)
	_, wrongKey, err := ed25519.GenerateKey(nil)
	must(t, err)
	for _, problem := range []string{"valid", "unsigned", "missing signature response", "bad signature",
		"wrong key", "tampered manifest", "noncanonical", "tampered archive", "wrong version",
		"wrong platform", "wrong filename", "wrong size", "downgrade", "stable to prerelease"} {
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
			signature := ed25519.Sign(key, manifest)
			switch problem {
			case "wrong key":
				signature = ed25519.Sign(wrongKey, manifest)
			case "bad signature":
				signature[0] ^= 1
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
			execPath := filepath.Join(t.TempDir(), "neutron")
			must(t, os.WriteFile(execPath, []byte("old binary"), 0755))
			err := localReleaseClient(srv).downloadAndReplace(context.Background(), &release, current, pub, "linux", "amd64", execPath)
			want := "old binary"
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
