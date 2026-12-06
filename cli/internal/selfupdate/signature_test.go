package selfupdate

import (
	"archive/tar"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cloudflare/circl/sign/mldsa/mldsa65"
)

type testSigner struct {
	edPub ed25519.PublicKey
	edKey ed25519.PrivateKey
	pqPub *mldsa65.PublicKey
	pqKey *mldsa65.PrivateKey
}

func newTestSigner(t *testing.T) testSigner {
	t.Helper()
	edPub, edKey, err := ed25519.GenerateKey(nil)
	must(t, err)
	pqPub, pqKey, err := mldsa65.GenerateKey(nil)
	must(t, err)
	return testSigner{edPub, edKey, pqPub, pqKey}
}

func (s testSigner) pqPubBytes() []byte {
	raw, _ := s.pqPub.MarshalBinary()
	return raw
}

func (s testSigner) keys() releaseKeys {
	return releaseKeys{ed25519: s.edPub, mldsa: s.pqPub}
}

func (s testSigner) sign(manifest []byte) (edSig, pqSig []byte) {
	pqSig = make([]byte, mldsa65.SignatureSize)
	if err := mldsa65.SignTo(s.pqKey, manifest, nil, true, pqSig); err != nil {
		panic(err)
	}
	return ed25519.Sign(s.edKey, manifest), pqSig
}

func TestRequiresDualSignature(t *testing.T) {
	for version, want := range map[string]bool{
		"0.5.0": false, "0.5.1": false, "0.5.1+build.7": false, "0.4.99": false,
		"0.5.2-rc.1": true, "0.5.2": true, "0.5.3": true, "0.6.0": true, "1.0.0": true,
		"not-a-version": true,
	} {
		if got := requiresDualSignature(version); got != want {
			t.Errorf("requiresDualSignature(%q) = %t, want %t", version, got, want)
		}
	}
}

func TestParseReleaseKeys(t *testing.T) {
	s := newTestSigner(t)
	ed := base64.StdEncoding.EncodeToString(s.edPub)
	pq := base64.StdEncoding.EncodeToString(s.pqPubBytes())
	if _, err := parseReleaseKeys(ed, pq); err != nil {
		t.Fatal(err)
	}
	for name, pair := range map[string][2]string{
		"no ed25519": {"", pq}, "no mldsa": {ed, ""}, "short mldsa": {ed, pq[:len(pq)-4]},
		"swapped": {pq, ed}, "not base64": {ed, "!" + pq[1:]},
	} {
		if _, err := parseReleaseKeys(pair[0], pair[1]); err == nil {
			t.Errorf("%s: parseReleaseKeys accepted an invalid pin", name)
		}
	}
}

// The staged rollout: legacy Ed25519-only releases stay installable, dual
// releases need both signatures, and a present ML-DSA signature must verify.
func TestDualSignatureRollout(t *testing.T) {
	useFixtureVersionReader(t)
	signer := newTestSigner(t)
	wrong := newTestSigner(t)
	for _, tc := range []struct {
		name, version, current string
		edOK, includePQ, pqOK  bool
		ok                     bool
	}{
		{"legacy Ed25519-only release", "0.5.1", "0.5.0", true, false, false, true},
		{"legacy release with valid ML-DSA", "0.5.1", "0.5.0", true, true, true, true},
		{"legacy release with bad ML-DSA", "0.5.1", "0.5.0", true, true, false, false},
		{"dual release", "0.5.2", "0.5.1", true, true, true, true},
		{"dual release without ML-DSA", "0.5.2", "0.5.1", true, false, false, false},
		{"dual release with bad ML-DSA", "0.5.2", "0.5.1", true, true, false, false},
		{"dual release with bad Ed25519", "0.5.2", "0.5.1", false, true, true, false},
		{"dual prerelease without ML-DSA", "0.5.2-rc.1", "0.5.2-rc.0", true, false, false, false},
		{"later release without ML-DSA", "0.6.0", "0.5.2", true, false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			archive := tarFixture(t, "neutron", tar.TypeReg, []byte("new binary"))
			asset, _ := archiveName(tc.version, "linux", "amd64")
			manifest := []byte(fmt.Sprintf("%s\n%s linux amd64 %s %d %x\n", manifestHeader, tc.version, asset, len(archive), sha256.Sum256(archive)))
			edSig, pqSig := signer.sign(manifest)
			if !tc.edOK {
				edSig, _ = wrong.sign(manifest)
			}
			if !tc.pqOK {
				_, pqSig = wrong.sign(manifest)
			}
			files := map[string][]byte{"/" + manifestName: manifest, "/" + signatureName: edSig, "/" + asset: archive}
			if tc.includePQ {
				files["/"+mldsaSignatureName] = pqSig
			}
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				data, found := files[r.URL.Path]
				if !found {
					http.NotFound(w, r)
					return
				}
				w.Write(data)
			}))
			defer srv.Close()
			release := Release{TagName: "cli/v" + tc.version}
			for name := range files {
				release.Assets = append(release.Assets, Asset{strings.TrimPrefix(name, "/"), srv.URL + name})
			}
			path := filepath.Join(t.TempDir(), "neutron")
			old := fmt.Sprintf("neutron version %s\n", tc.current)
			must(t, os.WriteFile(path, []byte(old), 0755))
			expected, err := snapshotExecutable(context.Background(), path)
			must(t, err)
			err = localReleaseClient(srv).downloadAndReplace(context.Background(), &release, tc.current, signer.keys(), "linux", "amd64", expected)
			if tc.ok != (err == nil) {
				t.Fatalf("ok=%t, err=%v", tc.ok, err)
			}
			got, _ := os.ReadFile(path)
			if want := map[bool]string{true: "new binary", false: old}[tc.ok]; string(got) != want {
				t.Fatalf("installed %q, want %q", got, want)
			}
		})
	}
}

// testdata/mldsa65-openssl-vector.txt was produced with OpenSSL 4.1
// (`openssl pkeyutl -sign -rawin` on an ML-DSA-65 key), the tool the hosted
// installer uses, so the Go verifier and the installer agree on encoding.
func TestOpenSSLMLDSAVector(t *testing.T) {
	data, err := os.ReadFile("testdata/mldsa65-openssl-vector.txt")
	must(t, err)
	fields := map[string]string{}
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		k, v, _ := strings.Cut(line, "=")
		fields[k] = v
	}
	msg, err := hex.DecodeString(fields["msg"])
	must(t, err)
	sig, err := hex.DecodeString(fields["sig"])
	must(t, err)
	raw, err := base64.StdEncoding.DecodeString(fields["pub"])
	must(t, err)
	var pk mldsa65.PublicKey
	must(t, pk.UnmarshalBinary(raw))
	if !mldsa65.Verify(&pk, msg, nil, sig) {
		t.Fatal("OpenSSL ML-DSA-65 signature did not verify")
	}
	msg[0] ^= 1
	if mldsa65.Verify(&pk, msg, nil, sig) {
		t.Fatal("tampered message verified")
	}
}
