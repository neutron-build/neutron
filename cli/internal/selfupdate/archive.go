package selfupdate

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

const maxBinaryBytes = int64(128 << 20)

func extractBinary(archivePath, format string, dst io.Writer, limit int64) error {
	if format == "zip" {
		zr, err := zip.OpenReader(archivePath)
		if err != nil {
			return err
		}
		defer zr.Close()
		if len(zr.File) != 1 || zr.File[0].Name != "neutron.exe" || !zr.File[0].Mode().IsRegular() {
			return fmt.Errorf("ZIP must contain only the regular file neutron.exe")
		}
		f := zr.File[0]
		if f.UncompressedSize64 == 0 || f.UncompressedSize64 > uint64(limit) {
			return fmt.Errorf("ZIP executable exceeds the extraction limit or is empty")
		}
		r, err := f.Open()
		if err != nil {
			return err
		}
		defer r.Close()
		return extractFile(dst, r, int64(f.UncompressedSize64), limit)
	}

	file, err := os.Open(archivePath)
	if err != nil {
		return err
	}
	defer file.Close()
	gz, err := gzip.NewReader(file)
	if err != nil {
		return err
	}
	defer gz.Close()
	// Count the whole tar stream, including headers and trailing padding.
	bounded := &io.LimitedReader{R: gz, N: limit + (1 << 20)}
	// Parse exactly the first header. The tar reader normally consumes PAX
	// and GNU extension records before returning a file, so keep them
	// outside the accepted single-file archive shape.
	var block [512]byte
	if _, err := io.ReadFull(bounded, block[:]); err != nil {
		return err
	}
	if block[156] != tar.TypeReg {
		return fmt.Errorf("tar must begin with a regular file header")
	}
	header, err := tar.NewReader(bytes.NewReader(block[:])).Next()
	if err != nil {
		return err
	}
	if header.Typeflag != tar.TypeReg || header.Name != "neutron" {
		return fmt.Errorf("tar must contain only the regular file neutron")
	}
	if err := extractFile(dst, io.LimitReader(bounded, header.Size), header.Size, limit); err != nil {
		return err
	}
	// Zero padding to the next block and two zero blocks must follow the
	// executable. Read through the gzip trailer to check its checksum.
	minPadding := (512-header.Size%512)%512 + 1024
	var paddingBytes int64
	var padding [4096]byte
	for {
		n, err := bounded.Read(padding[:])
		paddingBytes += int64(n)
		for _, b := range padding[:n] {
			if b != 0 {
				return fmt.Errorf("nonzero padding after tar end marker")
			}
		}
		if bounded.N == 0 {
			return fmt.Errorf("tar stream exceeds the extraction limit")
		}
		if err == io.EOF {
			if paddingBytes < minPadding || paddingBytes%512 != minPadding%512 {
				return fmt.Errorf("truncated tar end marker or padding")
			}
			return nil
		}
		if err != nil {
			return err
		}
	}
}

func extractFile(dst io.Writer, src io.Reader, size, limit int64) error {
	if size <= 0 || size > limit {
		return fmt.Errorf("executable exceeds the extraction limit or is empty")
	}
	n, err := io.Copy(dst, io.LimitReader(src, size+1))
	if err != nil {
		return err
	}
	if n != size {
		return fmt.Errorf("unexpected extracted executable size: %d, expected %d", n, size)
	}
	return nil
}

// InstalledExecutable records the binary on disk and its verified version
// when an upgrade starts.
type InstalledExecutable struct {
	path    string
	digest  [sha256.Size]byte
	version string
}

// Version returns the verified SemVer reported by the installed executable.
func (e InstalledExecutable) Version() string {
	return e.version
}

var installedVersionReader = readInstalledVersion

func readInstalledVersion(ctx context.Context, path string) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(probeCtx, path, "--version")
	cmd.Env = []string{"LC_ALL=C"}
	var out bytes.Buffer
	cmd.Stdout = &out
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("read installed executable version: %w", err)
	}
	line := strings.TrimSpace(out.String())
	if !strings.HasPrefix(line, "neutron version ") {
		return "", fmt.Errorf("unexpected installed executable version output %q", line)
	}
	ver := normalizeVersion(strings.TrimSpace(strings.TrimPrefix(line, "neutron version ")))
	if _, ok := parseSemverVersion(ver); !ok {
		return "", fmt.Errorf("installed executable reported invalid semver %q", ver)
	}
	return ver, nil
}

func SnapshotInstalledExecutable(ctx context.Context) (InstalledExecutable, error) {
	path, err := os.Executable()
	if err != nil {
		return InstalledExecutable{}, err
	}
	return snapshotExecutable(ctx, path)
}

func snapshotExecutable(ctx context.Context, path string) (InstalledExecutable, error) {
	path, err := filepath.EvalSymlinks(path)
	if err != nil {
		return InstalledExecutable{}, fmt.Errorf("resolve installed executable: %w", err)
	}
	lock, err := os.OpenFile(path+".update.lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return InstalledExecutable{}, fmt.Errorf("open upgrade lock: %w", err)
	}
	defer lock.Close()
	if err := lockFile(lock); err != nil {
		return InstalledExecutable{}, fmt.Errorf("acquire upgrade lock: %w", err)
	}
	digest, err := executableDigest(path)
	if err != nil {
		return InstalledExecutable{}, err
	}
	ver, err := installedVersionReader(ctx, path)
	if err != nil {
		return InstalledExecutable{}, err
	}
	return InstalledExecutable{path: path, digest: digest, version: ver}, nil
}

func executableDigest(path string) ([sha256.Size]byte, error) {
	var digest [sha256.Size]byte
	info, err := os.Lstat(path)
	if err != nil {
		return digest, err
	}
	if !info.Mode().IsRegular() || info.Size() > maxBinaryBytes {
		return digest, fmt.Errorf("invalid executable at %s", path)
	}
	file, err := os.Open(path)
	if err != nil {
		return digest, err
	}
	defer file.Close()
	h := sha256.New()
	n, err := io.Copy(h, io.LimitReader(file, maxBinaryBytes+1))
	if err != nil {
		return digest, err
	}
	if n != info.Size() {
		return digest, fmt.Errorf("executable changed while hashing: %s", path)
	}
	copy(digest[:], h.Sum(nil))
	return digest, nil
}

func installArchive(ctx context.Context, expected InstalledExecutable, release *Release, archivePath, format string) error {
	execPath := expected.path
	// Keep the lock file in place so every process locks the same inode.
	lock, err := os.OpenFile(execPath+".update.lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return fmt.Errorf("open upgrade lock: %w", err)
	}
	defer lock.Close()
	if err := lockFile(lock); err != nil {
		return fmt.Errorf("acquire upgrade lock: %w", err)
	}
	transaction := execPath + ".update"
	if err := recoverTransaction(execPath, transaction); err != nil {
		return fmt.Errorf("recover upgrade transaction: %w", err)
	}
	actual, err := executableDigest(execPath)
	if err != nil {
		return fmt.Errorf("verify installed executable: %w", err)
	}
	if actual != expected.digest {
		return fmt.Errorf("installed executable changed during upgrade")
	}
	installedVersion, err := installedVersionReader(ctx, execPath)
	if err != nil {
		return fmt.Errorf("verify installed executable version: %w", err)
	}
	installedSemver, ok := parseSemverVersion(normalizeVersion(installedVersion))
	if !ok {
		return fmt.Errorf("installed executable version %q is not valid semver", installedVersion)
	}
	if expected.version != "" && installedVersion != expected.version {
		return fmt.Errorf("installed executable changed during upgrade")
	}
	if release != nil {
		candidate, valid := eligibleRelease(release, len(installedSemver.prerelease) > 0)
		if !valid || compareParsedSemver(candidate, installedSemver) <= 0 {
			return fmt.Errorf("installed executable version %s supersedes candidate %s", installedVersion, release.TagName)
		}
	}
	if err := os.Mkdir(transaction, 0700); err != nil {
		return fmt.Errorf("open upgrade transaction: %w", err)
	}
	staged := filepath.Join(transaction, "new")
	backup := filepath.Join(transaction, "original")
	candidate := filepath.Join(transaction, "candidate")
	defer func() {
		os.Remove(staged)
		if _, err := os.Lstat(backup); errors.Is(err, os.ErrNotExist) {
			os.Remove(candidate)
			os.Remove(transaction)
		}
	}()
	f, err := os.OpenFile(staged, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	extractErr := extractBinary(archivePath, format, f, maxBinaryBytes)
	closeErr := f.Close()
	if err := errors.Join(extractErr, closeErr); err != nil {
		return fmt.Errorf("extract release executable: %w", err)
	}
	// This link identifies a completed replacement if the process exits
	// between the rename and verification.
	if err := os.Link(staged, candidate); err != nil {
		return fmt.Errorf("record staged executable: %w", err)
	}
	return swapBinary(execPath, staged, backup, os.Rename, verifySwap)
}

func recoverTransaction(execPath, transaction string) error {
	info, err := os.Lstat(transaction)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("invalid transaction directory at %s", transaction)
	}
	backup := filepath.Join(transaction, "original")
	candidate := filepath.Join(transaction, "candidate")
	original, err := os.Lstat(backup)
	switch {
	case err == nil:
		if !original.Mode().IsRegular() {
			return fmt.Errorf("invalid executable backup at %s", backup)
		}
		installed, err := os.Lstat(execPath)
		switch {
		case errors.Is(err, os.ErrNotExist):
			if err := os.Rename(backup, execPath); err != nil {
				return err
			}
		case err != nil:
			return err
		default:
			staged, candidateErr := os.Lstat(candidate)
			if !os.SameFile(original, installed) &&
				(candidateErr != nil || verifySwap(execPath, staged) != nil) {
				return fmt.Errorf("cannot verify installed executable; backup preserved at %s", backup)
			}
			if err := os.Remove(backup); err != nil {
				return err
			}
		}
	case !errors.Is(err, os.ErrNotExist):
		return err
	}
	for _, path := range []string{filepath.Join(transaction, "new"), candidate} {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return os.Remove(transaction)
}

func verifySwap(path string, staged os.FileInfo) error {
	installed, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !os.SameFile(staged, installed) || !installed.Mode().IsRegular() ||
		installed.Size() != staged.Size() ||
		(runtime.GOOS != "windows" && installed.Mode().Perm()&0111 == 0) {
		return fmt.Errorf("installed executable does not match the staged file")
	}
	return nil
}

func swapBinary(execPath, staged, backup string, rename func(string, string) error, verify func(string, os.FileInfo) error) error {
	f, err := os.OpenFile(staged, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	if err := errors.Join(f.Chmod(0755), f.Sync(), f.Close()); err != nil {
		return fmt.Errorf("prepare staged executable: %w", err)
	}
	info, err := os.Lstat(staged)
	if err != nil {
		return err
	}
	// A hard link keeps the original inode and mode intact across replacement.
	if err := os.Link(execPath, backup); err != nil {
		return fmt.Errorf("preserve original executable: %w", err)
	}
	if err := rename(staged, execPath); err != nil {
		return errors.Join(fmt.Errorf("replace executable: %w", err), os.Remove(backup))
	}
	if err := verify(execPath, info); err != nil {
		if restoreErr := rename(backup, execPath); restoreErr != nil {
			return fmt.Errorf("verify replacement: %v; rollback failed: %w; original preserved at %s", err, restoreErr, backup)
		}
		return fmt.Errorf("verify replacement (original restored): %w", err)
	}
	return os.Remove(backup)
}
