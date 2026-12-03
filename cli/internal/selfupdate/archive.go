package selfupdate

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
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

func installArchive(execPath, archivePath, format string) error {
	execPath, err := filepath.EvalSymlinks(execPath)
	if err != nil {
		return fmt.Errorf("resolve installed executable: %w", err)
	}
	// The transaction directory is beside the executable so both renames
	// stay on the same filesystem. mkdir also serializes concurrent upgrades.
	transaction := execPath + ".update"
	if err := os.Mkdir(transaction, 0700); err != nil {
		return fmt.Errorf("open upgrade transaction: %w", err)
	}
	defer os.Remove(transaction) // Preserve the directory if rollback leaves a backup.
	staged := filepath.Join(transaction, "new")
	defer os.Remove(staged)
	f, err := os.OpenFile(staged, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	extractErr := extractBinary(archivePath, format, f, maxBinaryBytes)
	closeErr := f.Close()
	if err := errors.Join(extractErr, closeErr); err != nil {
		return fmt.Errorf("extract release executable: %w", err)
	}
	return swapBinary(execPath, staged, filepath.Join(transaction, "original"), os.Rename, verifySwap)
}

func verifySwap(path string, staged os.FileInfo) error {
	installed, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !os.SameFile(staged, installed) || !installed.Mode().IsRegular() ||
		installed.Mode().Perm()&0111 == 0 || installed.Size() != staged.Size() {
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
