package sessioncube

import (
	"archive/zip"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"io/fs"
	"reflect"
	"testing"
)

func archiveLimits() ArchiveLimits {
	return ArchiveLimits{MaxBytes: 1024, MaxFileBytes: 512, MaxFiles: 10}
}

func TestWorkspaceArchiveRoundTrip(t *testing.T) {
	files := []WorkspaceFile{{Path: "notes/中文.txt", Mode: 0644, Data: []byte("hello")}, {Path: "run.sh", Mode: 0755, Data: []byte("echo ok")}}
	a, err := EncodeWorkspace(files, archiveLimits())
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeWorkspace(a, archiveLimits())
	if err != nil || !reflect.DeepEqual(got, files) {
		t.Fatalf("roundtrip mismatch: %v", err)
	}
	b, err := EncodeWorkspace(files, archiveLimits())
	if err != nil || !bytes.Equal(a.Data, b.Data) || a.SHA256 != b.SHA256 {
		t.Fatal("archive must be deterministic")
	}
}

func TestWorkspaceArchiveRejectsUnsafeSource(t *testing.T) {
	for _, name := range []string{"../outside", "/etc/passwd", "a/../b", "./file", "a//b", "C:/file", `a\b`, "", "a\x00b", "a\nb"} {
		t.Run(name, func(t *testing.T) {
			if _, err := EncodeWorkspace([]WorkspaceFile{{Path: name, Mode: 0644}}, archiveLimits()); err == nil {
				t.Fatal("unsafe path accepted")
			}
		})
	}
	for _, files := range [][]WorkspaceFile{
		{{Path: "f", Mode: 0644, Data: make([]byte, 513)}},
		{{Path: "f", Mode: 0644}, {Path: "f", Mode: 0644}},
		{{Path: "f", Mode: 0644}, {Path: "f/sub", Mode: 0644}},
		{{Path: "f", Mode: 04755}},
	} {
		if _, err := EncodeWorkspace(files, archiveLimits()); err == nil {
			t.Fatal("invalid source accepted")
		}
	}
}

func TestWorkspaceArchiveRejectsTamperingAndUnsafeEntries(t *testing.T) {
	a, err := EncodeWorkspace([]WorkspaceFile{{Path: "ok", Mode: 0644, Data: []byte("ok")}}, archiveLimits())
	if err != nil {
		t.Fatal(err)
	}
	if len(a.Data) == 0 {
		t.Fatal("archive is empty")
	}
	a.Data[0] ^= 1
	if _, err := DecodeWorkspace(a, archiveLimits()); err == nil {
		t.Fatal("digest mismatch accepted")
	}
	for _, item := range []struct {
		name string
		mode fs.FileMode
	}{{"../escape", 0644}, {"link", fs.ModeSymlink | 0777}, {"device", fs.ModeDevice | 0600}} {
		var b bytes.Buffer
		w := zip.NewWriter(&b)
		h := &zip.FileHeader{Name: item.name, Method: zip.Store}
		h.SetMode(item.mode)
		f, err := w.CreateHeader(h)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = f.Write([]byte("x")); err != nil {
			t.Fatal(err)
		}
		if err = w.Close(); err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(b.Bytes())
		if _, err := DecodeWorkspace(WorkspaceArchive{Data: b.Bytes(), SHA256: hex.EncodeToString(sum[:])}, archiveLimits()); err == nil {
			t.Fatal("unsafe archive entry accepted")
		}
	}
}

func TestWorkspaceArchiveEnforcesTotalAndCountLimits(t *testing.T) {
	files := []WorkspaceFile{{Path: "a", Mode: 0644, Data: []byte("aa")}, {Path: "b", Mode: 0644, Data: []byte("bb")}}
	a, err := EncodeWorkspace(files, archiveLimits())
	if err != nil {
		t.Fatal(err)
	}
	for _, limits := range []ArchiveLimits{{MaxBytes: 3, MaxFileBytes: 3, MaxFiles: 10}, {MaxBytes: 1024, MaxFileBytes: 512, MaxFiles: 1}, {}} {
		if _, err := EncodeWorkspace(files, limits); err == nil {
			t.Fatal("encode ignored limits")
		}
		if _, err := DecodeWorkspace(a, limits); err == nil {
			t.Fatal("decode ignored limits")
		}
	}
}
