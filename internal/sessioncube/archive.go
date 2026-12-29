package sessioncube

import (
	"archive/zip"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"io/fs"
	"path"
	"strings"
	"unicode/utf8"
)

type WorkspaceFile struct {
	Path string
	Mode uint32
	Data []byte
}

type ArchiveLimits struct {
	MaxBytes, MaxFileBytes int64
	MaxFiles               int
}
type WorkspaceArchive struct {
	Data   []byte
	SHA256 string
}

// EncodeWorkspace serializes a frozen, bounded regular-file manifest. Directory
// walking/quiescence is the provider adapter's responsibility. No symlink or
// device is represented, and credentials must never be staged into /workspace.
func EncodeWorkspace(files []WorkspaceFile, limits ArchiveLimits) (WorkspaceArchive, error) {
	if err := validateArchiveFiles(files, limits); err != nil {
		return WorkspaceArchive{}, err
	}
	var out bytes.Buffer
	w := zip.NewWriter(&out)
	for _, file := range files {
		h := &zip.FileHeader{Name: file.Path, Method: zip.Store}
		h.SetMode(fs.FileMode(file.Mode))
		f, err := w.CreateHeader(h)
		if err != nil {
			return WorkspaceArchive{}, err
		}
		if _, err := f.Write(file.Data); err != nil {
			return WorkspaceArchive{}, err
		}
	}
	if err := w.Close(); err != nil {
		return WorkspaceArchive{}, err
	}
	sum := sha256.Sum256(out.Bytes())
	return WorkspaceArchive{Data: out.Bytes(), SHA256: hex.EncodeToString(sum[:])}, nil
}

// DecodeWorkspace verifies the whole archive before returning files. SHA256
// must come from a committed trusted manifest, not an untrusted object header.
// Callers restore into a fresh staging tree, never over symlinks in a live tree.
func DecodeWorkspace(archive WorkspaceArchive, limits ArchiveLimits) ([]WorkspaceFile, error) {
	if err := limits.validate(); err != nil {
		return nil, err
	}
	if int64(len(archive.Data)) > limits.MaxBytes+int64(limits.MaxFiles)*1024+1024 {
		return nil, ErrLimit
	}
	sum := sha256.Sum256(archive.Data)
	if hex.EncodeToString(sum[:]) != archive.SHA256 {
		return nil, fmt.Errorf("%w: archive digest mismatch", ErrInvalid)
	}
	r, err := zip.NewReader(bytes.NewReader(archive.Data), int64(len(archive.Data)))
	if err != nil {
		return nil, fmt.Errorf("%w: invalid archive", ErrInvalid)
	}
	if len(r.File) > limits.MaxFiles {
		return nil, ErrLimit
	}
	files := make([]WorkspaceFile, 0, len(r.File))
	var total int64
	for _, file := range r.File {
		if !file.Mode().IsRegular() || file.Mode()&(fs.ModeSetuid|fs.ModeSetgid|fs.ModeSticky) != 0 {
			return nil, ErrInvalid
		}
		if file.UncompressedSize64 > uint64(limits.MaxFileBytes) || file.UncompressedSize64 > uint64(limits.MaxBytes-total) {
			return nil, ErrLimit
		}
		stream, err := file.Open()
		if err != nil {
			return nil, ErrInvalid
		}
		data, readErr := io.ReadAll(io.LimitReader(stream, int64(file.UncompressedSize64)+1))
		closeErr := stream.Close()
		if readErr != nil || closeErr != nil || uint64(len(data)) != file.UncompressedSize64 {
			return nil, ErrInvalid
		}
		total += int64(len(data))
		files = append(files, WorkspaceFile{Path: file.Name, Mode: uint32(file.Mode().Perm()), Data: data})
	}
	if err := validateArchiveFiles(files, limits); err != nil {
		return nil, err
	}
	return files, nil
}

func (limits ArchiveLimits) validate() error {
	if limits.MaxBytes < 1 || limits.MaxBytes > 100<<20 || limits.MaxFileBytes < 1 || limits.MaxFileBytes > limits.MaxBytes || limits.MaxFiles < 1 || limits.MaxFiles > 10000 {
		return fmt.Errorf("%w: invalid archive limits", ErrInvalid)
	}
	return nil
}

func validateArchiveFiles(files []WorkspaceFile, limits ArchiveLimits) error {
	if err := limits.validate(); err != nil {
		return err
	}
	if len(files) > limits.MaxFiles {
		return ErrLimit
	}
	names := make(map[string]bool, len(files))
	var total int64
	for _, f := range files {
		if !fs.ValidPath(f.Path) || f.Path == "." || len(f.Path) > 240 || !utf8.ValidString(f.Path) || strings.ContainsAny(f.Path, "\\:") || f.Mode & ^uint32(0777) != 0 || names[f.Path] {
			return fmt.Errorf("%w: unsafe archive entry", ErrInvalid)
		}
		for _, c := range f.Path {
			if c < 32 || c == 127 {
				return ErrInvalid
			}
		}
		if int64(len(f.Data)) > limits.MaxFileBytes {
			return ErrLimit
		}
		total += int64(len(f.Data))
		if total > limits.MaxBytes {
			return ErrLimit
		}
		names[f.Path] = true
	}
	for name := range names {
		for parent := path.Dir(name); parent != "."; parent = path.Dir(parent) {
			if names[parent] {
				return fmt.Errorf("%w: archive file/directory collision", ErrInvalid)
			}
		}
	}
	return nil
}
