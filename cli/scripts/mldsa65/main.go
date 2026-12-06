// Command mldsa65 creates and checks the ML-DSA-65 (FIPS 204) co-signature on
// the CLI release manifest. Signatures are pure ML-DSA-65 with an empty
// context, the same encoding `openssl pkeyutl -sign -rawin` (OpenSSL 3.5+)
// produces, so the installer can verify them with OpenSSL.
//
// The private key file holds the standard Base64 of the 32-byte FIPS 204 seed
// (one line). Public keys are standard Base64 of the raw 1952-byte key.
//
//	mldsa65 keygen <new-seed-file>      create a seed (0600), print the public key
//	mldsa65 pub <seed-file>             print the public key for a seed
//	mldsa65 sign <seed-file> <in> <out> write the raw 3309-byte signature
//	mldsa65 verify <public> <in> <sig>  exit 0 only for a valid signature
package main

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"os"

	"github.com/cloudflare/circl/sign/mldsa/mldsa65"
)

func readSeed(path string) (*mldsa65.PublicKey, *mldsa65.PrivateKey, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, nil, err
	}
	raw, err := base64.StdEncoding.Strict().DecodeString(string(bytes.TrimSpace(data)))
	if err != nil || len(raw) != mldsa65.SeedSize {
		return nil, nil, errors.New("seed file must hold the Base64 of a 32-byte ML-DSA-65 seed")
	}
	var seed [mldsa65.SeedSize]byte
	copy(seed[:], raw)
	pub, priv := mldsa65.NewKeyFromSeed(&seed)
	return pub, priv, nil
}

func encodePublic(pub *mldsa65.PublicKey) string {
	raw, _ := pub.MarshalBinary()
	return base64.StdEncoding.EncodeToString(raw)
}

func run(args []string) error {
	switch {
	case len(args) == 2 && args[0] == "keygen":
		var seed [mldsa65.SeedSize]byte
		if _, err := rand.Read(seed[:]); err != nil {
			return err
		}
		f, err := os.OpenFile(args[1], os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			return err
		}
		if _, err := fmt.Fprintln(f, base64.StdEncoding.EncodeToString(seed[:])); err != nil {
			f.Close()
			return err
		}
		if err := f.Close(); err != nil {
			return err
		}
		pub, _ := mldsa65.NewKeyFromSeed(&seed)
		fmt.Println(encodePublic(pub))
	case len(args) == 2 && args[0] == "pub":
		pub, _, err := readSeed(args[1])
		if err != nil {
			return err
		}
		fmt.Println(encodePublic(pub))
	case len(args) == 4 && args[0] == "sign":
		pub, priv, err := readSeed(args[1])
		if err != nil {
			return err
		}
		msg, err := os.ReadFile(args[2])
		if err != nil {
			return err
		}
		sig := make([]byte, mldsa65.SignatureSize)
		if err := mldsa65.SignTo(priv, msg, nil, true, sig); err != nil {
			return err
		}
		if !mldsa65.Verify(pub, msg, nil, sig) {
			return errors.New("fresh ML-DSA-65 signature failed to verify")
		}
		return os.WriteFile(args[3], sig, 0o644)
	case len(args) == 4 && args[0] == "verify":
		raw, err := base64.StdEncoding.Strict().DecodeString(args[1])
		if err != nil || len(raw) != mldsa65.PublicKeySize {
			return errors.New("invalid ML-DSA-65 public key")
		}
		var pub mldsa65.PublicKey
		if err := pub.UnmarshalBinary(raw); err != nil {
			return err
		}
		msg, err := os.ReadFile(args[2])
		if err != nil {
			return err
		}
		sig, err := os.ReadFile(args[3])
		if err != nil {
			return err
		}
		if len(sig) != mldsa65.SignatureSize || !mldsa65.Verify(&pub, msg, nil, sig) {
			return errors.New("invalid ML-DSA-65 signature")
		}
	default:
		return errors.New("usage: mldsa65 keygen <seed-file> | pub <seed-file> | sign <seed-file> <in> <out> | verify <public> <in> <sig>")
	}
	return nil
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "mldsa65:", err)
		os.Exit(1)
	}
}
